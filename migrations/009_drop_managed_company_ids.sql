-- 009 · 删除 users.managed_company_ids（第 ⑤ 步的最后一刀）
--
-- ════════════════════════════════════════════════════════════════════════════
-- 🔴 跑这个脚本之前，下面三件事必须已经完成。顺序错了会出事。
-- ════════════════════════════════════════════════════════════════════════════
--
--   1. aquareporter-api 已部署新版本 —— 不再读这一列
--      （access.ts / authService.ts / usersService.ts / controllersService.ts
--        全部改读 user_role_assignments）。
--      ✅ 2026-12-07 已部署。
--
--   2. sqltopg 已发新镜像 —— 不再写这一列
--      （本仓库 derive.js / upserts.js / sync-simple.js / initDatabase.js /
--        migration-user.js 五处已改）。
--
--   3. 新镜像至少成功跑过一轮同步：
--        SELECT id, host, finished_at, status, rows_written, trigger_source
--          FROM sync_runs ORDER BY id DESC LIMIT 3;
--      ⚠️ 要按 `host`（= 容器 id）对，别按时间猜 —— ACR 只留 latest 标签，
--         时间对不上过一次（2026-12-03 就误判过一回）。
--      ✅ 2026-12-07 已确认：容器 2bfe37f1518f 跑了两轮
--         37519 startup / 37520 scheduled，都是 success。
--
-- ⚠️ **第 2 步和第 3 步漏了会怎样**：旧镜像的 UPSERT_USERS 里还有
--    `managed_company_ids` 这个列名。列一删，**整轮同步直接报错**
--    （不是某一行失败 —— 四张表在同一个事务里，整轮回滚）。
--    从删列到新镜像上线之间的每一轮都会失败。
--
-- ⚠️ **DROP COLUMN 不可逆，数据拿不回来。** 跑之前先存一份：
--      SELECT user_id, managed_company_ids
--        FROM users WHERE array_length(managed_company_ids, 1) > 0;
--    （2026-12-07 实测 171 行）
--
-- 列上的 GIN 索引会随列一起消失，不用单独 DROP。
--
-- 背景与完整上线顺序：
--   Aquareporter-pro/docs/requirements/specs/R-134-step5-capping.md §7
-- ════════════════════════════════════════════════════════════════════════════

BEGIN;

SET LOCAL lock_timeout = '5s';

-- ── 安全闸：新模型必须已经覆盖所有旧 manager ────────────────────────────────
-- 有人在镜像列里是 manager、但 user_role_assignments 里没有对应行的话，
-- 删列 = 他静默失去 manager 权限。宁可中止，也不要删出一个查不出来的权限缺口。
DO $$
DECLARE
    n_lost    integer;
    n_mirror  integer;
    n_table   integer;
    sample    text;
BEGIN
    SELECT count(*) INTO n_mirror
      FROM users WHERE array_length(managed_company_ids, 1) > 0;

    SELECT count(DISTINCT user_id) INTO n_table
      FROM user_role_assignments
     WHERE role_key = 'manager' AND scope_type = 'company';

    SELECT count(*), COALESCE(string_agg(user_id::text, ', ' ORDER BY user_id), '')
      INTO n_lost, sample
      FROM (SELECT u.user_id
              FROM users u
             WHERE array_length(u.managed_company_ids, 1) > 0
               AND NOT EXISTS (
                   SELECT 1 FROM user_role_assignments r
                    WHERE r.user_id = u.user_id
                      AND r.role_key = 'manager'
                      AND r.scope_type = 'company')
             LIMIT 20) q;

    RAISE NOTICE '009 · 镜像列里的 manager：% 人', n_mirror;
    RAISE NOTICE '009 · 新表里的 manager  ：% 人', n_table;

    IF n_lost > 0 THEN
        RAISE EXCEPTION
            '009 · 中止：有 % 人只在镜像列里是 manager，新表里没有（user_id: %）。'
            ' 删列会让他们静默掉权。先把这些人补进 user_role_assignments 再来。',
            n_lost, sample;
    END IF;

    RAISE NOTICE '009 · 新表已完整覆盖旧 manager，可以删列。';
END $$;

ALTER TABLE users DROP COLUMN IF EXISTS managed_company_ids;

COMMIT;


-- ════════════════════════════════════════════════════════════════════════════
-- § 删完之后确认
-- ════════════════════════════════════════════════════════════════════════════
--
-- 1. 列确实没了：
--      SELECT column_name FROM information_schema.columns
--       WHERE table_name = 'users' AND column_name = 'managed_company_ids';
--      -- 期望 0 行
--
-- 2. 同步还活着（等两轮，约 4 分钟）：
--      SELECT id, finished_at, status, rows_written FROM sync_runs ORDER BY id DESC LIMIT 3;
--      -- 期望连续 success
--
-- 3. 全仓库扫一遍残留引用：
--      grep -rn "managed_company_ids" D:/workspace/Aquareporter-pro \
--                                     D:/workspace/sqltopg \
--                                     D:/workspace/adminpage
--      -- 期望只剩文档里的历史记述
--
-- 📌 `users.roles` **不在本次删除范围内**。19 个 super 的名单仍然同步进这一列，
--    降级为只读对账列（adminpage 卡片 ④ 第 1 格用它跟 user_role_assignments 对账）。
--    等 SQL Server 下线之后才删。见 R-134-step5-capping.md §4。
