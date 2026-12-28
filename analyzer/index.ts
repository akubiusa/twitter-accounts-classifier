import { randomUUID } from 'node:crypto'
import { hostname } from 'node:os'
import { Logger } from '@book000/node-utils'
import { getPrismaClient, getLeasePrismaClient, disconnectPrisma } from './db/client'
import { upsertComponentBuildIdentity } from './build-identity'
import { initMonitoring, captureException } from './monitoring/sentry'
import { runWorkerLoopOnce, type WorkerLoopDeps } from './worker-loop'
import {
  processReadModelRefresh,
  processLabelAggregateRefresh,
  processWeeklyReviewIngest,
  processBlockReconciliation,
  processRetentionSweep,
  processOperationCycleRefresh,
  processPostCompletionRefresh,
  processAccountSummaryRefresh,
  processAccountFindingRefresh,
  enqueueDailyRetentionSweep,
  enqueueWeeklyOrphanCheck,
  enqueueHourlyLabelAggregateRefresh,
  refreshReadModelFreshnessFromPolicy,
  handleWorkItemSettled,
} from './worker-processors'
import {
  enqueueAccountSummaryBootstrapIfNeeded,
  processAccountSummaryBootstrap,
} from './read-models/account-summary-bootstrap'
import { reconcileActiveOperationCycles } from './operations/reconcile-active-cycles'
import { getWorkerConcurrency } from './config/env'
import { DEFAULT_POLICY_PATH, loadPolicy, recordPolicyVersion } from './policy/load-policy'
import type { PrismaClient } from './generated/prisma'

const logger = Logger.configure('analyzer')

// Postgres の再作成は数十秒で終わるため、約 1 分を超えて続く失敗は障害として報告する。
const CONNECT_MAX_ATTEMPTS = 13
const CONNECT_RETRY_DELAY_MS = 5000

const TRANSIENT_CONNECT_MESSAGE =
  /the database system is (shutting down|starting up|in recovery mode|not (yet )?accepting connections)/

function isTransientConnectError(error: unknown): boolean {
  if (!(error instanceof Error)) return false
  // P1001 はサーバーへ到達できない場合のコード。
  if ('errorCode' in error && error.errorCode === 'P1001') return true
  return TRANSIENT_CONNECT_MESSAGE.test(error.message)
}

/**
 * 一時的な接続エラーの間は再試行しながら、全クライアントを接続する。
 * @param clients - 接続する Prisma クライアント
 */
async function connectWithRetry(clients: PrismaClient[]): Promise<void> {
  for (let attempt = 1; ; attempt += 1) {
    // Promise.all は接続中のクライアントを残して抜け、後続の切断が unhandled rejection になる。
    const results = await Promise.allSettled(clients.map((client) => client.$connect()))
    const failures = results.filter((result) => result.status === 'rejected')
    if (failures.length === 0) return

    const fatal = failures.find((failure) => !isTransientConnectError(failure.reason))
    if (fatal || attempt >= CONNECT_MAX_ATTEMPTS) throw (fatal ?? failures[0]).reason

    logger.warn(`database is not ready, retrying (${attempt}/${CONNECT_MAX_ATTEMPTS})`)
    await new Promise((resolve) => setTimeout(resolve, CONNECT_RETRY_DELAY_MS))
  }
}

/**
 * queue が空になるまで WorkItem を claim し続ける 1 レーン分の処理。
 * 複数レーンを並走させることで `ANALYZER_WORKER_CONCURRENCY` 分の並列 claim を実現する。
 * @param prisma - Prisma クライアント
 * @param deps - kind ごとの処理関数一式
 */
async function drainLane(prisma: PrismaClient, deps: WorkerLoopDeps): Promise<void> {
  let hasMore = true
  while (hasMore) {
    hasMore = await runWorkerLoopOnce(prisma, deps)
  }
}

/**
 * queue にある WorkItem を空になるまで処理して終了する。継続的な実行は
 * entrypoint.sh 側の sleep ループ (crawler/blocker と同じ形) に委ねる。
 */
export async function main(): Promise<void> {
  const prisma = getPrismaClient()
  const leasePrisma = getLeasePrismaClient()
  logger.info('analyzer starting')
  await connectWithRetry([prisma, leasePrisma])
  await upsertComponentBuildIdentity(prisma, 'analyzer')

  // 起動時に記録しておかないと、queue が空で 1 件も処理しなかった期間の
  // System 画面が適用中 policy 不明のままになる。
  await recordPolicyVersion(prisma, loadPolicy(DEFAULT_POLICY_PATH))
  // 一意制約により、同じ日付分は 2 度目以降 no-op になる。
  await enqueueDailyRetentionSweep(prisma, new Date())
  // 同じ週の分は 2 度目以降 no-op になる。
  await enqueueWeeklyOrphanCheck(prisma, new Date())
  // 一意制約により、同じ時間 bucket 分は 2 度目以降 no-op になる。
  await enqueueHourlyLabelAggregateRefresh(prisma, new Date())
  // WorkItem 完了時のみだと、queue が空で何も処理しない期間は
  // 経過時間による delayed/stale への遷移を検出できない。
  await refreshReadModelFreshnessFromPolicy(prisma)
  // 起点 Run が running のまま Cycle 未作成、または terminal 遷移直後で
  // downstream WorkItem が settle する前の Cycle 更新漏れを、pass ごとに自己修復する。
  await reconcileActiveOperationCycles(prisma)
  // winner-takes-all: 複数 worker が同時に起動しても bootstrap WorkItem は 1 件だけ enqueue される。
  await enqueueAccountSummaryBootstrapIfNeeded(prisma)

  const deps: WorkerLoopDeps = {
    leaseOwner: `${hostname()}-${process.pid}-${randomUUID()}`,
    leasePrisma,
    processReadModelRefresh,
    processLabelAggregateRefresh,
    processWeeklyReviewIngest,
    processBlockReconciliation,
    processRetentionSweep,
    processOperationCycleRefresh,
    processPostCompletionRefresh,
    processAccountSummaryRefresh,
    processAccountFindingRefresh,
    processAccountSummaryBootstrap,
    onWorkItemSettled: handleWorkItemSettled,
  }

  const concurrency = getWorkerConcurrency()
  await Promise.all(Array.from({ length: concurrency }, () => drainLane(prisma, deps)))
  logger.info('analyzer finished: queue drained')
}

// このモジュールを import しただけでは実際の起動処理が走らないようにするガード。
// 直接実行 (`node dist/index.js`) した場合のみ動作する。require/module は、
// CommonJS を採用する本プロジェクトでこれを判定するのに適した手段である。
// eslint-disable-next-line unicorn/prefer-module
if (require.main === module) {
  initMonitoring()
  main()
    .catch((error: unknown) => {
      logger.error('analyzer failed', error as Error)
      captureException(error)
      process.exitCode = 1
    })
    .finally(() => disconnectPrisma())
}
