-- 运单号分配演练库结构
-- 说明：本文件同时被两处使用，内容必须保持幂等（IF NOT EXISTS / ON CONFLICT）：
--   1. docker-compose 中挂载到 postgres 容器的 /docker-entrypoint-initdb.d/ 首次初始化
--   2. FastAPI 应用启动时自检执行（保证任何空库都能直接跑起来）

-- 单号分配器状态（单行表，id 恒为 TRUE；所有领号/切换都对该行 SELECT ... FOR UPDATE 串行化）
CREATE TABLE IF NOT EXISTS allocator_state (
    id            BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (id),
    switched      BOOLEAN NOT NULL DEFAULT FALSE,   -- 是否已切换
    max_no        BIGINT,                           -- 切换时值班员提交的单号上限
    old_cursor    BIGINT NOT NULL DEFAULT 1 CHECK (old_cursor >= 1),  -- 旧库下一个待领号（递增）
    new_cursor    BIGINT,                           -- 新库下一个待领号（从 max_no 递减）
    old_remaining BIGINT,                           -- 切换后旧库还可领的数量（切换前为 NULL=不限）
    new_remaining BIGINT NOT NULL DEFAULT 0,        -- 切换后新库还可领的数量（切换前恒 0）
    old_need      BIGINT,                           -- 切换时提交的旧库需求量（审计用）
    new_need      BIGINT,                           -- 切换时提交的新库需求量（审计用）
    switched_at   TIMESTAMPTZ
);

INSERT INTO allocator_state (id) VALUES (TRUE) ON CONFLICT DO NOTHING;

-- 新库领号暂停控制（单行表，id 恒为 TRUE，独立于 allocator_state 热点行）。
-- 设计要点：暂停/恢复只改这张表，绝不触碰 allocator_state 状态行，
-- 因此即使另一事务正用 FOR UPDATE 锁住发号状态行，暂停设置也能立即写入并生效；
-- 该表不在 /admin/reset 中清理，服务重启或重置演练后暂停设置仍然保留。
--   paused     : 新库领号是否暂停
--   generation : 暂停次数（单调递增，不随恢复回退）。领号请求在进入临界区前先记下
--                当时的 generation，落锁后若发现 generation 已变化，说明处理期间
--                发生过暂停，即使此刻已经恢复也必须退回（防止在途请求扣配额）。
--   paused_at / resumed_at / reason : 审计字段
CREATE TABLE IF NOT EXISTS new_claim_control (
    id         BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (id),
    paused     BOOLEAN NOT NULL DEFAULT FALSE,
    generation BIGINT NOT NULL DEFAULT 0,
    reason     TEXT,
    paused_at  TIMESTAMPTZ,
    resumed_at TIMESTAMPTZ
);

INSERT INTO new_claim_control (id) VALUES (TRUE) ON CONFLICT DO NOTHING;

-- 领号台账：每一次成功领号落一行；写单时把状态从 claimed 翻成 written
CREATE TABLE IF NOT EXISTS number_claims (
    id              BIGSERIAL PRIMARY KEY,
    side            TEXT NOT NULL CHECK (side IN ('old', 'new')),
    number          BIGINT NOT NULL CHECK (number > 0),
    status          TEXT NOT NULL DEFAULT 'claimed' CHECK (status IN ('claimed', 'written')),
    idempotency_key TEXT,                           -- 客户端幂等键，可空
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    written_at      TIMESTAMPTZ,
    UNIQUE (side, number)                           -- 同一侧同一个号只会被领出一次
);

-- 幂等键唯一（NULL 不参与约束，允许匿名领号）
CREATE UNIQUE INDEX IF NOT EXISTS number_claims_side_key_uidx
    ON number_claims (side, idempotency_key) WHERE idempotency_key IS NOT NULL;

-- 两张运单表演练新旧两库
CREATE TABLE IF NOT EXISTS waybills_old (
    number     BIGINT PRIMARY KEY CHECK (number > 0),
    cargo      TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS waybills_new (
    number     BIGINT PRIMARY KEY CHECK (number > 0),
    cargo      TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
