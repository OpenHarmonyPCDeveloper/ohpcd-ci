-- 1001: CI 功能包的基线文件——建立 CI 的全部表（构建运行、作业、尝试、环境与部署保护规则）。
--
-- 服务端拆分（docs/server-split.md 第 5.4 节）之后，CI 的迁移文件与内核的分开，版本号用 1001–1999 这一段，
-- 每份以一条基线文件开头。这一份是 CI 的第一个文件；之后的迁移从 1002 起编号。
--
-- 每条语句都写成「不存在才建」：拆分前的版本已经升到 032 的库上什么都不建，只在登记表里记一行；全新的库、
-- 以及只装了内核的库之后再加 CI 功能包，都由这个文件建出全部表。它要用到内核的表，所以总在内核的文件之后执行。
--
-- 内容是拆分前 011、014、015、017 建出的结构（导出与改写办法同内核的基线文件）。另有一处不在那些表里：
-- 审计链的类别加上 run（构建这一类的审计链）——拆分前它是 011 给内核的 audit_chains 表加的。
--
-- 重复执行是空操作。

CREATE TABLE IF NOT EXISTS repo_environment_branch_rules (
    rule_id uuid NOT NULL,
    env_id uuid NOT NULL,
    ref_type text NOT NULL,
    pattern text NOT NULL,
    created_by text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT repo_environment_branch_rules_ref_type_check CHECK ((ref_type = ANY (ARRAY['branch'::text, 'tag'::text])))
);

CREATE TABLE IF NOT EXISTS repo_environment_reviewers (
    env_id uuid NOT NULL,
    username text NOT NULL
);

CREATE TABLE IF NOT EXISTS repo_environment_variables (
    env_id uuid NOT NULL,
    name text NOT NULL,
    value text NOT NULL,
    updated_by text,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);

CREATE TABLE IF NOT EXISTS repo_environments (
    env_id uuid NOT NULL,
    tenant_id uuid NOT NULL,
    repo_id uuid NOT NULL,
    name text NOT NULL,
    wait_timer_min integer,
    prevent_self_review boolean DEFAULT false NOT NULL,
    admin_bypass boolean DEFAULT true NOT NULL,
    branch_policy text DEFAULT 'none'::text NOT NULL,
    created_by text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_by text,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT repo_environments_branch_policy_check CHECK ((branch_policy = ANY (ARRAY['none'::text, 'selected'::text]))),
    CONSTRAINT repo_environments_wait_timer_min_check CHECK (((wait_timer_min >= 1) AND (wait_timer_min <= 43200)))
);

CREATE TABLE IF NOT EXISTS run_attempts (
    run_id uuid NOT NULL,
    attempt integer NOT NULL,
    status text DEFAULT 'queued'::text NOT NULL,
    conclusion text,
    error text,
    started_at timestamp with time zone,
    completed_at timestamp with time zone,
    created_by text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT run_attempts_attempt_check CHECK ((attempt > 0)),
    CONSTRAINT run_attempts_conclusion_check CHECK (((conclusion IS NULL) OR (conclusion = ANY (ARRAY['success'::text, 'failure'::text, 'cancelled'::text, 'timed_out'::text, 'skipped'::text, 'startup_failure'::text])))),
    CONSTRAINT run_attempts_status_check CHECK ((status = ANY (ARRAY['queued'::text, 'action_required'::text, 'completed'::text])))
);

CREATE TABLE IF NOT EXISTS run_jobs (
    job_id uuid NOT NULL,
    run_id uuid NOT NULL,
    tenant_id uuid NOT NULL,
    key text NOT NULL,
    name text NOT NULL,
    task_id uuid,
    spec jsonb NOT NULL,
    needs jsonb DEFAULT '[]'::jsonb NOT NULL,
    status text DEFAULT 'waiting'::text NOT NULL,
    conclusion text,
    result jsonb,
    outputs jsonb DEFAULT '{}'::jsonb NOT NULL,
    "position" integer DEFAULT 0 NOT NULL,
    error text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    started_at timestamp with time zone,
    completed_at timestamp with time zone,
    attempt integer DEFAULT 1 NOT NULL,
    deployment jsonb,
    CONSTRAINT run_jobs_conclusion_check CHECK (((conclusion IS NULL) OR (conclusion = ANY (ARRAY['success'::text, 'failure'::text, 'cancelled'::text, 'timed_out'::text, 'skipped'::text])))),
    CONSTRAINT run_jobs_status_check CHECK ((status = ANY (ARRAY['waiting'::text, 'queued'::text, 'completed'::text])))
);

CREATE TABLE IF NOT EXISTS runs (
    run_id uuid NOT NULL,
    tenant_id uuid NOT NULL,
    repo_id uuid NOT NULL,
    run_number integer NOT NULL,
    run_attempt integer DEFAULT 1 NOT NULL,
    provider text NOT NULL,
    delivery_id text NOT NULL,
    event_name text NOT NULL,
    event jsonb DEFAULT '{}'::jsonb NOT NULL,
    workflow_path text NOT NULL,
    workflow_name text,
    head_sha text DEFAULT ''::text NOT NULL,
    head_ref text DEFAULT ''::text NOT NULL,
    base_ref text,
    display_title text,
    status text DEFAULT 'queued'::text NOT NULL,
    conclusion text,
    error text,
    created_by text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    started_at timestamp with time zone,
    completed_at timestamp with time zone,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    cancel_requested_at timestamp with time zone,
    concurrency_group text,
    concurrency_cancel_in_progress boolean DEFAULT false NOT NULL,
    concurrency_queue text DEFAULT 'single'::text NOT NULL,
    CONSTRAINT runs_conclusion_check CHECK (((conclusion IS NULL) OR (conclusion = ANY (ARRAY['success'::text, 'failure'::text, 'cancelled'::text, 'timed_out'::text, 'skipped'::text, 'startup_failure'::text])))),
    CONSTRAINT runs_run_number_check CHECK ((run_number > 0)),
    CONSTRAINT runs_status_check CHECK ((status = ANY (ARRAY['queued'::text, 'action_required'::text, 'completed'::text])))
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_repo_environments_name ON repo_environments USING btree (repo_id, lower(name));

CREATE INDEX IF NOT EXISTS idx_run_jobs_run ON run_jobs USING btree (run_id, "position");

CREATE INDEX IF NOT EXISTS idx_runs_concurrency ON runs USING btree (repo_id, concurrency_group) WHERE ((concurrency_group IS NOT NULL) AND (status <> 'completed'::text));

CREATE INDEX IF NOT EXISTS idx_runs_open ON runs USING btree (updated_at) WHERE (status <> 'completed'::text);

CREATE INDEX IF NOT EXISTS idx_runs_repo ON runs USING btree (repo_id, run_number DESC);

CREATE UNIQUE INDEX IF NOT EXISTS run_jobs_attempt_name_uidx ON run_jobs USING btree (run_id, attempt, name);

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'repo_environment_branch_rules_env_id_ref_type_pattern_key' AND conrelid = 'repo_environment_branch_rules'::regclass) THEN
        ALTER TABLE ONLY repo_environment_branch_rules
            ADD CONSTRAINT repo_environment_branch_rules_env_id_ref_type_pattern_key UNIQUE (env_id, ref_type, pattern);
    END IF;
END
$$;

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'repo_environment_branch_rules_pkey' AND conrelid = 'repo_environment_branch_rules'::regclass) THEN
        ALTER TABLE ONLY repo_environment_branch_rules
            ADD CONSTRAINT repo_environment_branch_rules_pkey PRIMARY KEY (rule_id);
    END IF;
END
$$;

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'repo_environment_reviewers_pkey' AND conrelid = 'repo_environment_reviewers'::regclass) THEN
        ALTER TABLE ONLY repo_environment_reviewers
            ADD CONSTRAINT repo_environment_reviewers_pkey PRIMARY KEY (env_id, username);
    END IF;
END
$$;

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'repo_environment_variables_pkey' AND conrelid = 'repo_environment_variables'::regclass) THEN
        ALTER TABLE ONLY repo_environment_variables
            ADD CONSTRAINT repo_environment_variables_pkey PRIMARY KEY (env_id, name);
    END IF;
END
$$;

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'repo_environments_pkey' AND conrelid = 'repo_environments'::regclass) THEN
        ALTER TABLE ONLY repo_environments
            ADD CONSTRAINT repo_environments_pkey PRIMARY KEY (env_id);
    END IF;
END
$$;

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'run_attempts_pkey' AND conrelid = 'run_attempts'::regclass) THEN
        ALTER TABLE ONLY run_attempts
            ADD CONSTRAINT run_attempts_pkey PRIMARY KEY (run_id, attempt);
    END IF;
END
$$;

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'run_jobs_pkey' AND conrelid = 'run_jobs'::regclass) THEN
        ALTER TABLE ONLY run_jobs
            ADD CONSTRAINT run_jobs_pkey PRIMARY KEY (job_id);
    END IF;
END
$$;

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'run_jobs_task_id_key' AND conrelid = 'run_jobs'::regclass) THEN
        ALTER TABLE ONLY run_jobs
            ADD CONSTRAINT run_jobs_task_id_key UNIQUE (task_id);
    END IF;
END
$$;

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'runs_pkey' AND conrelid = 'runs'::regclass) THEN
        ALTER TABLE ONLY runs
            ADD CONSTRAINT runs_pkey PRIMARY KEY (run_id);
    END IF;
END
$$;

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'runs_repo_id_run_number_key' AND conrelid = 'runs'::regclass) THEN
        ALTER TABLE ONLY runs
            ADD CONSTRAINT runs_repo_id_run_number_key UNIQUE (repo_id, run_number);
    END IF;
END
$$;

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'runs_tenant_id_delivery_id_workflow_path_key' AND conrelid = 'runs'::regclass) THEN
        ALTER TABLE ONLY runs
            ADD CONSTRAINT runs_tenant_id_delivery_id_workflow_path_key UNIQUE (tenant_id, delivery_id, workflow_path);
    END IF;
END
$$;

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'repo_environment_branch_rules_env_id_fkey' AND conrelid = 'repo_environment_branch_rules'::regclass) THEN
        ALTER TABLE ONLY repo_environment_branch_rules
            ADD CONSTRAINT repo_environment_branch_rules_env_id_fkey FOREIGN KEY (env_id) REFERENCES repo_environments(env_id) ON DELETE CASCADE;
    END IF;
END
$$;

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'repo_environment_reviewers_env_id_fkey' AND conrelid = 'repo_environment_reviewers'::regclass) THEN
        ALTER TABLE ONLY repo_environment_reviewers
            ADD CONSTRAINT repo_environment_reviewers_env_id_fkey FOREIGN KEY (env_id) REFERENCES repo_environments(env_id) ON DELETE CASCADE;
    END IF;
END
$$;

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'repo_environment_variables_env_id_fkey' AND conrelid = 'repo_environment_variables'::regclass) THEN
        ALTER TABLE ONLY repo_environment_variables
            ADD CONSTRAINT repo_environment_variables_env_id_fkey FOREIGN KEY (env_id) REFERENCES repo_environments(env_id) ON DELETE CASCADE;
    END IF;
END
$$;

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'repo_environments_repo_id_fkey' AND conrelid = 'repo_environments'::regclass) THEN
        ALTER TABLE ONLY repo_environments
            ADD CONSTRAINT repo_environments_repo_id_fkey FOREIGN KEY (repo_id) REFERENCES repositories(repo_id) ON DELETE CASCADE;
    END IF;
END
$$;

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'repo_environments_tenant_id_fkey' AND conrelid = 'repo_environments'::regclass) THEN
        ALTER TABLE ONLY repo_environments
            ADD CONSTRAINT repo_environments_tenant_id_fkey FOREIGN KEY (tenant_id) REFERENCES tenants(tenant_id);
    END IF;
END
$$;

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'run_attempts_run_id_fkey' AND conrelid = 'run_attempts'::regclass) THEN
        ALTER TABLE ONLY run_attempts
            ADD CONSTRAINT run_attempts_run_id_fkey FOREIGN KEY (run_id) REFERENCES runs(run_id) ON DELETE CASCADE;
    END IF;
END
$$;

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'run_jobs_run_id_fkey' AND conrelid = 'run_jobs'::regclass) THEN
        ALTER TABLE ONLY run_jobs
            ADD CONSTRAINT run_jobs_run_id_fkey FOREIGN KEY (run_id) REFERENCES runs(run_id) ON DELETE CASCADE;
    END IF;
END
$$;

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'run_jobs_task_id_fkey' AND conrelid = 'run_jobs'::regclass) THEN
        ALTER TABLE ONLY run_jobs
            ADD CONSTRAINT run_jobs_task_id_fkey FOREIGN KEY (task_id) REFERENCES tasks(task_id);
    END IF;
END
$$;

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'run_jobs_tenant_id_fkey' AND conrelid = 'run_jobs'::regclass) THEN
        ALTER TABLE ONLY run_jobs
            ADD CONSTRAINT run_jobs_tenant_id_fkey FOREIGN KEY (tenant_id) REFERENCES tenants(tenant_id);
    END IF;
END
$$;

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'runs_repo_id_fkey' AND conrelid = 'runs'::regclass) THEN
        ALTER TABLE ONLY runs
            ADD CONSTRAINT runs_repo_id_fkey FOREIGN KEY (repo_id) REFERENCES repositories(repo_id);
    END IF;
END
$$;

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'runs_tenant_id_fkey' AND conrelid = 'runs'::regclass) THEN
        ALTER TABLE ONLY runs
            ADD CONSTRAINT runs_tenant_id_fkey FOREIGN KEY (tenant_id) REFERENCES tenants(tenant_id);
    END IF;
END
$$;

COMMENT ON TABLE repo_environment_branch_rules IS '环境选定的分支与标签：部署的分支与标签规则设为 selected 时，这次运行的 ref 匹配其中一条才能部署';

COMMENT ON TABLE repo_environment_reviewers IS '环境的必需的审查者：其中一个批准作业就能继续；全部由服务层限定在 6 个以内';

COMMENT ON TABLE repo_environment_variables IS '环境变量：只给用到这个环境的作业，只经 vars 上下文可用；明文存储（同 GitHub 的配置变量）';

COMMENT ON TABLE repo_environments IS '仓库的环境（Actions 的 deployment environment）：部署保护规则与环境密钥、环境变量的归属';

COMMENT ON COLUMN repo_environments.wait_timer_min IS '等待计时器（分钟，1..43200）：审查通过之后作业再等这么久；空 = 不等待';

COMMENT ON COLUMN repo_environments.branch_policy IS 'none = 不限制；selected = 只有 repo_environment_branch_rules 里匹配这次运行的 ref 的分支 / 标签能部署';

COMMENT ON TABLE run_attempts IS '一次运行的每一次尝试：runs 表上只有最新一次尝试的值，历史尝试（结论、起止时间、发起人）从这里查';

COMMENT ON COLUMN run_attempts.created_by IS '发起这一次尝试的人：第 1 次是触发构建的人，之后是点重新运行的人';

COMMENT ON TABLE run_jobs IS 'run 里的一个作业（矩阵展开后的每一行各一条）；对应一条 ci.actions 任务';

COMMENT ON COLUMN run_jobs.attempt IS '这一行属于第几次尝试（首次运行是 1）。重新运行只为重跑的作业插新行，没有重跑的作业仍是上一次尝试的那一行';

COMMENT ON COLUMN run_jobs.deployment IS '作业声明的环境与它等保护规则的进展：{environment, env_id, state, since, timer_started_at, reviews, bypass}；没声明环境的作业为空';

COMMENT ON TABLE runs IS '一次 workflow 执行：一个事件 × 一个 workflow 文件';

COMMENT ON COLUMN runs.cancel_requested_at IS '整个 run 被请求取消的时间；非空时不再派发新作业，还没开始的作业一律记 cancelled';

COMMENT ON COLUMN runs.concurrency_group IS '并发组名（workflow 的 concurrency.group 求值之后的值，一律按小写存）；空 = 没有并发组。 同一仓库里同一组同时只跑一个 run，后来的排队：status 为 queued 且 started_at 为空的就是在排队';

COMMENT ON COLUMN runs.concurrency_cancel_in_progress IS 'true：新来的运行把组里正在跑的那个取消（concurrency.cancel-in-progress）';

COMMENT ON COLUMN runs.concurrency_queue IS '排队方式：single（缺省，组里只留一个等待中的运行，新来的顶掉旧的）或 max（最多排 100 个）';

-- 审计链的类别加上构建（run）。内核的基线文件建出的约束只有 task、worker、system 三种；这里换成四种取值的。
-- 拆分前的版本已经升到 032 的库上它本来就是四种，什么都不做。
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint
                   WHERE conname = 'audit_chains_chain_kind_check' AND conrelid = 'audit_chains'::regclass
                     AND pg_get_constraintdef(oid) LIKE '%''run''%') THEN
        ALTER TABLE ONLY audit_chains DROP CONSTRAINT audit_chains_chain_kind_check;
        ALTER TABLE ONLY audit_chains
            ADD CONSTRAINT audit_chains_chain_kind_check CHECK ((chain_kind = ANY (ARRAY['task'::text, 'worker'::text, 'system'::text, 'run'::text])));
    END IF;
END
$$;
