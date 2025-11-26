create table if not exists nodes (
    id text primary key,
    name text,
    uptime_seconds bigint,
    last_heartbeat timestamp with time zone,
    is_leader boolean default false
);

create table if not exists metrics (
    id serial primary key,
    node_id text,
    cpu_usage float,
    gpu_usage float,
    mem_usage float,
    created_at timestamp with time zone default now()
);