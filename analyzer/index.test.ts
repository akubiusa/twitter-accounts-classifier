import { describe, expect, it, vi } from 'vitest'

const connect = vi.fn().mockResolvedValue(undefined)
const leaseConnect = vi.fn().mockResolvedValue(undefined)
const mainPrisma = { $connect: connect }
const leasePrisma = { $connect: leaseConnect }
const runWorkerLoopOnce = vi.fn().mockResolvedValueOnce(true).mockResolvedValue(false)
const recordPolicyVersion = vi.fn().mockResolvedValue('hash')
const upsertComponentBuildIdentity = vi.fn().mockResolvedValue(undefined)

vi.mock('./db/client', () => ({
  getPrismaClient: () => mainPrisma,
  getLeasePrismaClient: () => leasePrisma,
  disconnectPrisma: vi.fn().mockResolvedValue(undefined),
}))

vi.mock('./build-identity', () => ({
  upsertComponentBuildIdentity: (...args: unknown[]): unknown =>
    upsertComponentBuildIdentity(...args),
}))

vi.mock('./policy/load-policy', () => ({
  DEFAULT_POLICY_PATH: '/policy.json',
  loadPolicy: vi.fn().mockReturnValue({ schemaVersion: 1, policyVersion: 'v1', rules: [] }),
  recordPolicyVersion: (...args: unknown[]): unknown => recordPolicyVersion(...args),
}))

vi.mock('./worker-loop', () => ({
  runWorkerLoopOnce: (...args: unknown[]): unknown => runWorkerLoopOnce(...args),
}))

const reconcileActiveOperationCycles = vi.fn().mockResolvedValue(undefined)

vi.mock('./operations/reconcile-active-cycles', () => ({
  reconcileActiveOperationCycles: (...args: unknown[]): unknown =>
    reconcileActiveOperationCycles(...args),
}))

vi.mock('./worker-processors', () => ({
  processReadModelRefresh: vi.fn(),
  processLabelAggregateRefresh: vi.fn(),
  processWeeklyReviewIngest: vi.fn(),
  processBlockReconciliation: vi.fn(),
  processRetentionSweep: vi.fn(),
  processOperationCycleRefresh: vi.fn(),
  processPostCompletionRefresh: vi.fn(),
  processAccountSummaryRefresh: vi.fn(),
  processAccountFindingRefresh: vi.fn(),
  enqueueDailyRetentionSweep: vi.fn().mockResolvedValue(undefined),
  enqueueWeeklyOrphanCheck: vi.fn().mockResolvedValue(undefined),
  enqueueHourlyLabelAggregateRefresh: vi.fn().mockResolvedValue(undefined),
  refreshReadModelFreshnessFromPolicy: vi.fn().mockResolvedValue(undefined),
  handleWorkItemSettled: vi.fn(),
}))

vi.mock('./read-models/account-summary-bootstrap', () => ({
  enqueueAccountSummaryBootstrapIfNeeded: vi.fn().mockResolvedValue(undefined),
  processAccountSummaryBootstrap: vi.fn(),
}))

describe('main', () => {
  it('例外を投げずに $connect を呼び、queue が空になるまで claim して終了する', async () => {
    const { main } = await import('./index')

    await expect(main()).resolves.toBeUndefined()
    expect(connect).toHaveBeenCalledTimes(1)
    expect(leaseConnect).toHaveBeenCalledTimes(1)
    expect(upsertComponentBuildIdentity).toHaveBeenCalledWith(mainPrisma, 'analyzer')
    expect(runWorkerLoopOnce).toHaveBeenCalledWith(
      mainPrisma,
      expect.objectContaining({ leasePrisma }),
    )
    expect(reconcileActiveOperationCycles).toHaveBeenCalledWith(mainPrisma)
  })

  it('起動時に適用中 policy を記録する', async () => {
    const { main } = await import('./index')

    await main()

    expect(recordPolicyVersion).toHaveBeenCalled()
  })
})

async function runMain(): Promise<unknown> {
  const { main } = await import('./index')
  connect.mockClear()
  vi.useFakeTimers()
  try {
    const result = main().then(
      () => 'ok',
      (error: unknown) => error,
    )
    await vi.runAllTimersAsync()
    return await result
  } finally {
    vi.useRealTimers()
  }
}

describe('main の起動時接続', () => {
  const transient = new Error('FATAL: the database system is shutting down')

  it.each([
    transient,
    new Error('FATAL: the database system is starting up'),
    new Error('FATAL: the database system is in recovery mode'),
    new Error('FATAL: the database system is not yet accepting connections'),
    Object.assign(new Error("Can't reach database server"), { errorCode: 'P1001' }),
  ])('一時的な接続エラーは再試行する: $message', async (error) => {
    connect.mockRejectedValueOnce(error)

    await expect(runMain()).resolves.toBe('ok')
    expect(connect).toHaveBeenCalledTimes(2)
  })

  it('一時的でないエラーは再試行せずに投げる', async () => {
    const fatal = new Error('password authentication failed')
    leaseConnect.mockRejectedValueOnce(fatal)

    await expect(runMain()).resolves.toBe(fatal)
    expect(connect).toHaveBeenCalledTimes(1)
  })

  it('上限まで失敗が続けばエラーを投げる', async () => {
    connect.mockRejectedValue(transient)

    await expect(runMain()).resolves.toBe(transient)
    expect(connect).toHaveBeenCalledTimes(13)
    connect.mockResolvedValue(undefined)
  })
})
