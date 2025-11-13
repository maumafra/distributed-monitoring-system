insert into nodes (
    id,
    name,
    uptime_seconds,
    last_heartbeat,
    is_leader
) values (
    $1,
    $2,
    $3,
    now(),
    false
)
on conflict (id) do
update set  uptime_seconds = excluded.uptime_seconds,
            last_heartbeat = excluded.last_heartbeat;