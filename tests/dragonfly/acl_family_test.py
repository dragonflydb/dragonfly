import asyncio
import logging
import os
import tempfile
import time

import async_timeout
import pytest

import redis
from redis import asyncio as aioredis

from . import dfly_args
from .utility import assert_eventually, info_tick_timer


async def test_acl_setuser(async_client):
    await async_client.execute_command("ACL SETUSER kostas")
    result = await async_client.execute_command("ACL LIST")
    assert 2 == len(result)
    assert "user kostas off resetchannels -@all $all" in result

    await async_client.execute_command("ACL SETUSER kostas ON")
    result = await async_client.execute_command("ACL LIST")
    assert "user kostas on resetchannels -@all $all" in result

    await async_client.execute_command("ACL SETUSER kostas +@list +@string +@admin")
    result = await async_client.execute_command("ACL LIST")
    # TODO consider printing to lowercase
    assert "user kostas on resetchannels -@all +@list +@string +@admin $all" in result

    await async_client.execute_command("ACL SETUSER kostas -@list -@admin")
    result = await async_client.execute_command("ACL LIST")
    assert "user kostas on resetchannels -@all +@string -@list -@admin $all" in result

    # mix and match
    await async_client.execute_command("ACL SETUSER kostas +@list -@string")
    result = await async_client.execute_command("ACL LIST")
    assert "user kostas on resetchannels -@all -@admin +@list -@string $all" in result

    # mix and match interleaved
    await async_client.execute_command("ACL SETUSER kostas +@set -@set +@set")
    result = await async_client.execute_command("ACL LIST")
    assert "user kostas on resetchannels -@all -@admin +@list -@string +@set $all" in result

    await async_client.execute_command("ACL SETUSER kostas +@all")
    result = await async_client.execute_command("ACL LIST")
    assert "user kostas on resetchannels -@admin +@list -@string +@set +@all $all" in result

    # commands
    await async_client.execute_command("ACL SETUSER kostas +set +get +hset")
    result = await async_client.execute_command("ACL LIST")
    assert (
        "user kostas on resetchannels -@admin +@list -@string +@set +@all +set +get +hset $all"
        in result
    )

    await async_client.execute_command("ACL SETUSER kostas -set -get +hset")
    result = await async_client.execute_command("ACL LIST")
    assert (
        "user kostas on resetchannels -@admin +@list -@string +@set +@all -set -get +hset $all"
        in result
    )

    # interleaved
    await async_client.execute_command("ACL SETUSER kostas -hset +get -get -@all")
    result = await async_client.execute_command("ACL LIST")
    assert (
        "user kostas on resetchannels -@admin +@list -@string +@set -set -hset -get -@all $all"
        in result
    )

    # interleaved with categories
    await async_client.execute_command("ACL SETUSER kostas +@string +get -get +set")
    result = await async_client.execute_command("ACL LIST")
    assert (
        "user kostas on resetchannels -@admin +@list +@set -hset -@all +@string -get +set $all"
        in result
    )


async def test_acl_categories(async_client):
    await async_client.execute_command(
        "ACL SETUSER vlad ON >mypass -@all +@string +@list +@connection ~*"
    )

    result = await async_client.execute_command("AUTH vlad mypass")
    assert result == "OK"

    result = await async_client.execute_command("SET foo bar")
    assert result == "OK"

    result = await async_client.execute_command("LPUSH mykey space_monkey")
    assert result == 1

    # This should fail, vlad does not have @admin
    with pytest.raises(redis.exceptions.ResponseError):
        result = await async_client.execute_command("ACL SETUSER vlad ON >mypass")

    # This should fail, vlad does not have @sortedset
    with pytest.raises(redis.exceptions.ResponseError):
        await async_client.execute_command("ZADD myset 1 two")

    result = await async_client.execute_command("AUTH default nopass")
    assert result == "OK"

    # Make vlad an admin
    await async_client.execute_command("ACL SETUSER vlad -@string")
    assert result == "OK"

    result = await async_client.execute_command("AUTH vlad mypass")
    assert result == "OK"

    with pytest.raises(redis.exceptions.ResponseError):
        await async_client.execute_command("GET foo")

    result = await async_client.execute_command("AUTH default nopass")
    assert result == "OK"

    # Vlad goes rogue starts giving admin stats to random users
    await async_client.execute_command("ACL SETUSER adi >adi +@admin")
    assert result == "OK"

    # Vlad can now execute everything
    await async_client.execute_command("ACL SETUSER vlad +@all")
    assert result == "OK"

    await async_client.execute_command("ZADD myset 1 two")
    assert result == "OK"


async def test_acl_commands(async_client):
    await async_client.execute_command("ACL SETUSER random ON >mypass -@all +set +get ~*")

    result = await async_client.execute_command("AUTH random mypass")
    assert result == "OK"

    result = await async_client.execute_command("SET foo bar")
    assert result == "OK"

    with pytest.raises(redis.exceptions.ResponseError):
        await async_client.execute_command("ZADD myset 1 two")


async def test_acl_cat_commands_multi_exec_squash(df_factory):
    df = df_factory.create(multi_exec_squash=True, port=1111)

    df.start()

    # Testing acl categories
    client = aioredis.Redis(port=df.port, decode_responses=True)
    res = await client.execute_command("ACL SETUSER kk ON >kk +@transaction +@string ~*")
    assert res == "OK"

    res = await client.execute_command("AUTH kk kk")
    assert res == "OK"

    await client.execute_command("MULTI")
    assert res == "OK"
    for x in range(33):
        await client.execute_command(f"SET x{x} {x}")
    await client.execute_command("EXEC")

    await client.aclose()
    client = aioredis.Redis(port=df.port, decode_responses=True)

    # NOPERM while executing multi
    await client.execute_command("ACL SETUSER kk -@string +@list")
    assert res == "OK"
    await client.execute_command("AUTH kk kk")
    assert res == "OK"
    await client.execute_command("MULTI")
    assert res == "OK"

    with pytest.raises(redis.exceptions.NoPermissionError):
        await client.execute_command("SET x bar")
    # The transaction keeps collecting after the queue-time error and EXEC aborts all of it.
    assert await client.execute_command("RPUSH l a") == "QUEUED"
    with pytest.raises(redis.exceptions.ExecAbortError):
        await client.execute_command("EXEC")
    assert await client.execute_command("LLEN l") == 0
    await client.aclose()

    # NOPERM between multi and exec
    admin_client = aioredis.Redis(port=df.port, decode_responses=True)
    res = await client.execute_command("ACL SETUSER kk +@string")
    assert res == "OK"

    client = aioredis.Redis(port=df.port, decode_responses=True)
    res = await client.execute_command("AUTH kk kk")
    assert res == "OK"
    # CLIENT has permissions, starts MULTI and issues a bunch of SET commands
    await client.execute_command("MULTI")
    assert res == "OK"
    for x in range(33):
        await client.execute_command(f"SET x{x} {x}")

    # revokes permissions after MULTI; ACL checks were done when the commands were queued,
    # so already-queued SET commands still execute successfully on EXEC
    res = await admin_client.execute_command("ACL SETUSER kk -@string")
    assert res == "OK"

    res = await client.execute_command("EXEC")
    for res in res:
        assert res == "OK"

    await admin_client.aclose()
    await client.aclose()

    # Testing acl commands
    client = aioredis.Redis(port=df.port, decode_responses=True)
    res = await client.execute_command("ACL SETUSER myuser ON >kk +@transaction +set ~*")
    assert res == "OK"

    await client.execute_command("AUTH myuser kk")
    assert "OK" == await client.execute_command("MULTI")
    await client.execute_command("SET x bar")
    await client.execute_command("EXEC")

    # NOPERM between multi and exec
    admin_client = aioredis.Redis(port=df.port, decode_responses=True)
    res = await admin_client.execute_command("ACL SETUSER myuser -set")
    assert res == "OK"

    # NOPERM while executing multi
    await client.execute_command("MULTI")

    # retry for a few seconds while the ACL SETUSER propagates, some SET commands might get through
    start = time.time()
    denied = False
    while not denied and time.time() - start < 10:
        try:
            await client.execute_command("SET x bar")
            await asyncio.sleep(0.1)
        except redis.exceptions.NoPermissionError:
            denied = True
        except Exception as e:
            assert False, f"failed with unexpected error: {e}"
    assert denied, "all SET commands succeeded unexpectedly defying ACL"


async def test_acl_deluser(df_server):
    client = df_server.client()

    assert await client.execute_command("ACL SETUSER george ON >pass +@transaction +set ~*") == "OK"
    assert await client.execute_command("AUTH george pass") == "OK"

    assert await client.execute_command("MULTI") == "OK"
    assert await client.execute_command("SET the_answer 42") == "QUEUED"

    admin_client = df_server.client()
    assert await admin_client.execute_command("ACL DELUSER george") == 1

    # the connection was destroyed so EXEC will be executed in the new connection without MULTI
    with pytest.raises(redis.exceptions.ResponseError):
        await client.execute_command("EXEC")

    assert await client.execute_command("ACL WHOAMI") == "default"


script = """
for i = 1, 280000 do
  redis.call('SET', 'key', i)
  redis.call('SET', 'key1', i)
  redis.call('SET', 'key2', i)
  redis.call('SET', 'key3', i)
end
"""


@pytest.mark.debug_only
@dfly_args(
    {
        "proactor_threads": 8,
        "num_shards": 7,
        "conn_io_threads": 1,
        "conn_io_thread_start": 7,
        "shard_round_robin_prefix": "key",
    }
)
async def test_acl_del_user_while_running_lua_script(df_server):
    # Disable client-side retries: newer redis-py versions retry a ConnectionError by
    # default, which would silently resend EVAL on a fresh (unauthenticated) connection
    # instead of letting it propagate here.
    from redis.backoff import NoBackoff
    from redis.retry import Retry

    client = aioredis.Redis(port=df_server.port, retry=Retry(NoBackoff(), 0))
    await client.execute_command("ACL SETUSER kostas ON >kk +@string +@scripting ~*")
    await client.execute_command("AUTH kostas kk")
    admin_client = aioredis.Redis(port=df_server.port, decode_responses=True)

    eval_task = asyncio.create_task(client.eval(script, 4, "key", "key1", "key2", "key3"))

    # Let the script start
    await asyncio.sleep(0.1)

    # Delete the user while the script is running
    await admin_client.execute_command("ACL DELUSER kostas")

    # We expect the connection to be closed, so eval task should raise ConnectionError
    with pytest.raises(redis.exceptions.ConnectionError):
        await eval_task

    @assert_eventually(timeout=20)
    async def check_keys_written():
        for i in range(1, 4):
            res = await admin_client.get(f"key{i}")
            assert res == "280000"

    await check_keys_written()


@pytest.mark.debug_only
@dfly_args(
    {"proactor_threads": 2, "num_shards": 1, "conn_io_threads": 1, "conn_io_thread_start": 1}
)
async def test_acl_with_long_running_script(df_server):
    client = aioredis.Redis(port=df_server.port)
    await client.execute_command("ACL SETUSER roman ON >yoman +@string +@scripting ~*")
    await client.execute_command("AUTH roman yoman")
    admin_client = aioredis.Redis(port=df_server.port, decode_responses=True)

    eval_task = asyncio.create_task(client.eval(script, 4, "key", "key1", "key2", "key3"))

    # Let the script start
    await asyncio.sleep(0.1)

    # Change permissions while the script is running
    await admin_client.execute_command("ACL SETUSER roman -@string -@scripting")

    # The script should continue and finish successfully
    await eval_task

    for i in range(1, 4):
        res = await admin_client.get(f"key{i}")
        assert res == "280000"


def create_temp_file(content, tmp_dir):
    file = tempfile.NamedTemporaryFile(mode="w", dir=tmp_dir, delete=False)
    acl = os.path.join(tmp_dir, file.name)
    file.write(content)
    file.flush()
    return acl


@dfly_args({"port": 1111})
async def test_good_acl_file(df_factory, tmp_dir):
    # The hash below is password temp
    acl = create_temp_file(
        "USER MrFoo ON #a6864eb339b0e1f6e00d75293a8840abf069a2c0fe82e6e53af6ac099793c1d5 >mypass &bar &r*nd",
        tmp_dir,
    )
    df = df_factory.create(aclfile=acl)

    df.start()
    client = df.client()

    await client.execute_command("ACL LOAD")
    result = await client.execute_command("ACL LIST")
    assert 2 == len(result)
    assert (
        "user MrFoo on #ea71c25a7a60224 #a6864eb339b0e1f resetchannels &bar &r*nd -@all $all"
        in result
        or "user MrFoo on #a6864eb339b0e1f #ea71c25a7a60224 resetchannels &bar &r*nd -@all $all"
        in result
    )
    assert "user default on nopass ~* &* +@all $all" in result
    await client.execute_command("ACL SETUSER MrFoo +@all $0")
    # Check multiple passwords work
    assert "OK" == await client.execute_command("AUTH mypass")
    assert "OK" == await client.execute_command("AUTH temp")
    assert "OK" == await client.execute_command("AUTH default")
    await client.execute_command("ACL DELUSER MrFoo")

    await client.execute_command("ACL SETUSER roy ON >mypass +@string +hset $1")
    await client.execute_command("ACL SETUSER shahar >mypass +@set $2")
    await client.execute_command("ACL SETUSER vlad ~foo ~bar* +@string $3 NAMESPACE:team")
    vlad_rule = "user vlad off ~foo ~bar* resetchannels -@all +@string $3 namespace:TEAM"

    result = await client.execute_command("ACL LIST")
    assert 4 == len(result)
    assert "user roy on #ea71c25a7a60224 resetchannels -@all +@string +hset $1" in result
    assert "user shahar off #ea71c25a7a60224 resetchannels -@all +@set $2" in result
    assert vlad_rule in result
    assert "user default on nopass ~* &* +@all $all" in result

    result = await client.execute_command("ACL DELUSER shahar")
    assert result == 1

    await client.execute_command("ACL SAVE")

    # A failed save must leave the previous file intact.
    for name in ("two words", "two\nlines", "trailing\r"):
        await client.execute_command("ACL", "SETUSER", "vlad", f"NAMESPACE:{name}")
        with pytest.raises(redis.exceptions.ResponseError, match="Cannot save namespace"):
            await client.execute_command("ACL SAVE")

    await client.execute_command("ACL LOAD")

    result = await client.execute_command("ACL LIST")
    assert 3 == len(result)
    assert "user roy on #ea71c25a7a60224 resetchannels -@all +@string +hset $1" in result
    assert vlad_rule in result
    assert "user default on nopass ~* &* +@all $all" in result


@pytest.mark.parametrize("command", ["LOAD", "SETUSER"])
async def test_acl_updates_default_user_connections(df_factory, tmp_dir, command):
    admin_rule = "user admin on >pass ~* &* +@all\n"
    acl = create_temp_file("user default on nopass ~* &* +@all\n" + admin_rule, tmp_dir)
    df = df_factory.create(aclfile=acl)
    df.start()

    async def subscribe(channel):
        reader, writer = await asyncio.open_connection("127.0.0.1", df.port)
        writer.write(f"SUBSCRIBE {channel}\r\n".encode())
        await reader.readuntil(b":1\r\n")
        return reader, writer

    default_client = aioredis.Redis(
        port=df.port, decode_responses=True, single_connection_client=True
    )
    assert await default_client.set("foo", "bar")
    kept_reader, kept_writer = await subscribe("news")
    dropped_reader, dropped_writer = await subscribe("secret")

    admin = df.client()
    await admin.execute_command("AUTH admin pass")
    if command == "LOAD":
        with open(acl, "w") as f:
            f.write("user default on nopass ~* &news -@all +ping +publish\n" + admin_rule)
        await admin.execute_command("ACL LOAD")
    else:
        await admin.execute_command("ACL SETUSER default resetchannels &news -@all +ping +publish")

    # Updates reach open connections asynchronously after the reply.
    @assert_eventually
    async def get_denied():
        try:
            await default_client.get("foo")
        except redis.exceptions.NoPermissionError:
            return
        assert False, "GET still allowed"

    await get_denied()
    assert await default_client.ping()

    # Subscribers on channels forbidden by the new rules should be dropped.
    async with async_timeout.timeout(5):
        assert await dropped_reader.read() == b""

    publisher = df.client()
    await publisher.execute_command("PUBLISH news hello")
    async with async_timeout.timeout(5):
        await kept_reader.readuntil(b"hello\r\n")

    for writer in (kept_writer, dropped_writer):
        writer.close()
    await publisher.aclose()
    await default_client.aclose()


async def test_acl_load_keeps_connections_of_remaining_users(df_factory, tmp_dir):
    acl = create_temp_file(
        "user default on nopass ~* +@all\n"
        "user kept on >pass ~* +@all\n"
        "user moved on >pass ~* +@all\n"
        "user gone on >pass ~* +@all\n",
        tmp_dir,
    )
    df = df_factory.create(aclfile=acl)
    df.start()

    async def connect(user):
        reader, writer = await asyncio.open_connection("127.0.0.1", df.port)
        writer.write(f"AUTH {user} pass\r\n".encode())
        assert await reader.readline() == b"+OK\r\n"
        return reader, writer

    kept_reader, kept_writer = await connect("kept")
    moved_reader, moved_writer = await connect("moved")
    gone_reader, gone_writer = await connect("gone")

    # The last record for kept omits NAMESPACE, so it uses the default namespace.
    with open(acl, "w") as f:
        f.write(
            "user default on nopass ~* +@all\n"
            "user kept on >pass NAMESPACE:other ~* +@all\n"
            "user kept on >pass ~* -@all +ping\n"
            "user moved on >pass NAMESPACE:other ~* +@all\n"
        )
    await df.client().execute_command("ACL LOAD")

    # Like Valkey, a remaining user stays connected with its reloaded rules.
    @assert_eventually
    async def kept_denied():
        kept_writer.write(b"GET foo\r\n")
        assert (await kept_reader.readline()).startswith(b"-NOPERM")

    await kept_denied()
    kept_writer.write(b"PING\r\n")
    assert await kept_reader.readline() == b"+PONG\r\n"

    # Removed users and users moved to another namespace are disconnected.
    for reader in (gone_reader, moved_reader):
        async with async_timeout.timeout(5):
            assert await reader.read() == b""

    for writer in (kept_writer, moved_writer, gone_writer):
        writer.close()


async def test_acl_no_auth_commands(df_server):
    admin = df_server.client()
    await admin.execute_command("ACL SETUSER noauth_locked on >pass ~* -@all")
    await admin.execute_command("ACL SETUSER noauth_other on >pass ~* +@all")
    client = aioredis.Redis(
        port=df_server.port, decode_responses=True, single_connection_client=True
    )

    # Like Valkey, a user without permissions can still switch users or reset the connection.
    assert await client.execute_command("AUTH noauth_locked pass") == "OK"
    await client.execute_command("HELLO 2 AUTH noauth_other pass")
    assert await client.execute_command("AUTH noauth_locked pass") == "OK"
    assert await client.execute_command("RESET") == "RESET"

    # HELLO cannot switch users inside a script.
    with pytest.raises(redis.exceptions.ResponseError, match="not allowed from script"):
        await client.eval("return redis.call('HELLO', '2', 'AUTH', 'noauth_locked', 'pass')", 0)

    await client.aclose()
    await admin.aclose()


async def test_acl_log(async_client):
    res = await async_client.execute_command("ACL LOG")
    assert [] == res

    await async_client.execute_command("ACL SETUSER elon >mars ON +@string +@dangerous ~*")

    with pytest.raises(redis.exceptions.AuthenticationError):
        await async_client.execute_command("AUTH elon wrong")

    res = await async_client.execute_command("ACL LOG")
    assert 1 == len(res)
    assert res[0]["reason"] == "AUTH"
    assert res[0]["object"] == "AUTH"
    assert res[0]["username"] == "elon"

    await async_client.execute_command("ACL LOG RESET")
    res = await async_client.execute_command("ACL LOG")
    assert 0 == len(res)

    res = await async_client.execute_command("AUTH elon mars")
    res = await async_client.execute_command("SET mykey 22")

    with pytest.raises(redis.exceptions.ResponseError):
        await async_client.execute_command("hset mk kk 22")

    res = await async_client.execute_command("ACL LOG")
    assert 1 == len(res)
    assert res[0]["reason"] == "COMMAND"
    assert res[0]["object"] == "HSET"
    assert res[0]["username"] == "elon"

    with pytest.raises(redis.exceptions.ResponseError):
        await async_client.execute_command("LPUSH mylist 2")

    res = await async_client.execute_command("ACL LOG")
    assert 2 == len(res)

    res = await async_client.execute_command("ACL LOG RESET")
    await async_client.execute_command("ACL SETUSER elon resetkeys ~foo")

    with pytest.raises(redis.exceptions.ResponseError):
        await async_client.execute_command("SET bar val")

    res = await async_client.execute_command("ACL LOG")
    assert 1 == len(res)
    assert res[0]["reason"] == "KEY"
    assert res[0]["object"] == "SET"
    assert res[0]["username"] == "elon"


@dfly_args({"port": 1111, "admin_port": 1112, "requirepass": "mypass"})
async def test_require_pass(df_factory):
    df = df_factory.create()
    df.start()

    client = aioredis.Redis(port=df.port)

    with pytest.raises(redis.exceptions.AuthenticationError):
        await client.execute_command("AUTH default wrongpass")

    client = aioredis.Redis(password="mypass", port=df.port, decode_responses=True)

    res = await client.execute_command("AUTH default mypass")
    assert res == "OK"

    res = await client.execute_command("CONFIG SET requirepass newpass")
    assert res == "OK"

    res = await client.execute_command("AUTH default newpass")
    assert res == "OK"

    client = aioredis.Redis(password="newpass", port=df.admin_port, decode_responses=True)

    await client.execute_command("SET foo 44")
    res = await client.execute_command("GET foo")
    assert res == "44"


@dfly_args({"port": 1111, "requirepass": "temp"})
async def test_require_pass_with_acl_file_order(df_factory, tmp_dir):
    acl = create_temp_file(
        "USER default ON >jordan ~* +@all",
        tmp_dir,
    )

    df = df_factory.create(aclfile=acl)
    df.start()

    client = aioredis.Redis(username="default", password="jordan", port=df.port)

    assert await client.set("foo", "bar")


async def test_acl_reset_requires_auth_after_default_password(df_factory):
    df = df_factory.create()
    df.start()
    client = aioredis.Redis(port=df.port, decode_responses=True, single_connection_client=True)
    assert await client.ping()

    # Like Valkey, RESET checks the default user's current password.
    await client.execute_command("ACL SETUSER default resetpass >secret")
    assert await client.execute_command("RESET") == "RESET"
    with pytest.raises(redis.exceptions.AuthenticationError, match="Authentication required"):
        await client.get("foo")

    await client.aclose()


async def test_set_acl_file(async_client: aioredis.Redis, tmp_dir):
    # Note the extra space below, it's intented to also check that we properly parse extra spaces
    acl_file_content = "USER    roy ON #ea71c25a7a602246b4c39824b855678894a96f43bb9b71319c39700a1e045222 +@string +@fast +hset\nUSER john on nopass +@string"

    acl = create_temp_file(acl_file_content, tmp_dir)

    await async_client.execute_command(f"CONFIG SET aclfile {acl}")

    await async_client.execute_command("ACL LOAD")

    result = await async_client.execute_command("ACL LIST")
    assert 3 == len(result)

    result = await async_client.execute_command("AUTH roy mypass")
    assert result == "OK"

    result = await async_client.execute_command("AUTH john nopass")
    assert result == "OK"


@dfly_args({"proactor_threads": 1})
async def test_set_len_acl_log(async_client):
    res = await async_client.execute_command("ACL LOG")
    assert [] == res

    await async_client.execute_command("ACL SETUSER elon >mars ON +@string +@dangerous")

    for x in range(7):
        with pytest.raises(redis.exceptions.AuthenticationError):
            await async_client.execute_command("AUTH elon wrong")

    res = await async_client.execute_command("ACL LOG")
    assert 7 == len(res)

    await async_client.execute_command("CONFIG SET acllog_max_len 3")

    res = await async_client.execute_command("ACL LOG")
    assert 3 == len(res)

    await async_client.execute_command("CONFIG SET acllog_max_len 10")

    for x in range(7):
        with pytest.raises(redis.exceptions.AuthenticationError):
            await async_client.execute_command("AUTH elon wrong")

    res = await async_client.execute_command("ACL LOG")
    assert 10 == len(res)


async def test_acl_keys(async_client):
    await async_client.execute_command("ACL SETUSER mrkeys ON >mrkeys allkeys +@admin")
    await async_client.execute_command("AUTH mrkeys mrkeys")

    with pytest.raises(redis.exceptions.ResponseError):
        await async_client.execute_command("SET foo bar")

    await async_client.execute_command(
        "ACL SETUSER mrkeys ON >mrkeys resetkeys +@string ~foo ~bar* ~dr*gon"
    )

    with pytest.raises(redis.exceptions.ResponseError):
        await async_client.execute_command("SET random rand")

    assert "OK" == await async_client.execute_command("SET foo val")
    assert "OK" == await async_client.execute_command("SET bar val")
    assert "OK" == await async_client.execute_command("SET barsomething val")
    assert "OK" == await async_client.execute_command("SET dragon val")

    await async_client.execute_command("ACL SETUSER mrkeys ON >mrkeys allkeys +@sortedset")
    assert "OK" == await async_client.execute_command("SET random rand")

    await async_client.execute_command(
        "ACL SETUSER mrkeys ON >mrkeys resetkeys resetkeys %R~foo %W~bar"
    )

    with pytest.raises(redis.exceptions.ResponseError):
        await async_client.execute_command("SET foo val")
    assert "val" == await async_client.execute_command("GET foo")

    with pytest.raises(redis.exceptions.ResponseError):
        await async_client.execute_command("GET bar")
    assert "OK" == await async_client.execute_command("SET bar val")

    await async_client.execute_command("ACL SETUSER mrkeys resetkeys ~bar* +@sortedset")
    assert 1 == await async_client.execute_command("ZADD barz1 1 val1")
    assert 1 == await async_client.execute_command("ZADD barz2 1 val2")
    # reject because bonus key does not match
    with pytest.raises(redis.exceptions.ResponseError):
        await async_client.execute_command("ZUNIONSTORE destkey 2 barz1 barz2")


async def test_geosearchstore_acl(df_server):
    admin = df_server.client()
    user = df_server.client()
    cmd = "GEOSEARCHSTORE out secret FROMMEMBER member BYRADIUS 100 km"

    await admin.execute_command("DEL out secret")
    await admin.execute_command("ACL DELUSER gssuser")

    await admin.execute_command("GEOADD secret 13.361389 38.115556 member")
    await admin.execute_command("ZADD out 1 placeholder")

    await admin.execute_command("ACL SETUSER gssuser ON >pass +GEOSEARCHSTORE +@geo +ZRANGE")

    await admin.execute_command("ACL SETUSER gssuser resetkeys %W~secret %RW~out")
    await user.execute_command("AUTH gssuser pass")
    with pytest.raises(redis.exceptions.NoPermissionError):
        await user.execute_command(cmd)
    assert await user.execute_command("ZRANGE out 0 -1") == ["placeholder"]

    await admin.execute_command("ACL SETUSER gssuser resetkeys %R~out %R~secret")
    with pytest.raises(redis.exceptions.NoPermissionError):
        await user.execute_command(cmd)

    await admin.execute_command("ACL SETUSER gssuser resetkeys %RW~out %R~secret")
    # retry for a few seconds while the ACL SETUSER propagates to the other connection
    start = time.time()
    stored = None
    while stored is None and time.time() - start < 10:
        try:
            stored = await user.execute_command(cmd)
        except redis.exceptions.NoPermissionError:
            await asyncio.sleep(0.1)
    assert stored == 1, "GEOSEARCHSTORE stayed denied after the grant was acknowledged"
    assert "member" in await user.execute_command("ZRANGE out 0 -1")

    await admin.execute_command("ACL SETUSER gssuser -GEOSEARCHSTORE")
    revoked = df_server.client()
    await revoked.execute_command("AUTH gssuser pass")
    with pytest.raises(redis.exceptions.NoPermissionError):
        await revoked.execute_command(cmd)


async def test_geosearchstore_acl_dryrun(async_client):
    cmd = "GEOSEARCHSTORE out secret FROMMEMBER member BYRADIUS 100 km"

    await async_client.execute_command("ACL SETUSER gssuser ON >pass +GEOSEARCHSTORE +@geo")
    await async_client.execute_command("ACL SETUSER gssuser resetkeys %W~secret %RW~out")
    resp = await async_client.execute_command(f"ACL DRYRUN gssuser {cmd}")
    assert "no permissions" in resp.lower()

    await async_client.execute_command("ACL SETUSER gssuser resetkeys %RW~out %R~secret")
    assert await async_client.execute_command(f"ACL DRYRUN gssuser {cmd}") == "OK"

    await async_client.execute_command("ACL SETUSER gssuser -GEOSEARCHSTORE")
    resp = await async_client.execute_command(f"ACL DRYRUN gssuser {cmd}")
    assert "no permissions" in resp.lower()


@assert_eventually
async def wait_for_client_disconnect(admin, client_id):
    # Eviction can finish after the command replies; check the old ID in case the client reconnects.
    assert all(int(client["id"]) != client_id for client in await admin.client_list())


async def test_namespaces(df_server):
    admin = df_server.client()
    assert await admin.execute_command("SET foo admin") == "OK"
    assert await admin.execute_command("GET foo") == "admin"

    # Create ns space named 'ns1'
    await admin.execute_command("ACL SETUSER adi NAMESPACE:ns1 ON >adi_pass +@all ~*")

    adi = df_server.client()
    assert await adi.execute_command("AUTH adi adi_pass") == "OK"
    assert await adi.execute_command("SET foo bar") == "OK"
    assert await adi.execute_command("GET foo") == "bar"
    assert await admin.execute_command("GET foo") == "admin"

    # Adi and Shahar are on the same team
    await admin.execute_command("ACL SETUSER shahar NAMESPACE:ns1 ON >shahar_pass +@all ~*")

    shahar = df_server.client()
    assert await shahar.execute_command("AUTH shahar shahar_pass") == "OK"
    assert await shahar.execute_command("GET foo") == "bar"
    assert await shahar.execute_command("SET foo bar2") == "OK"
    assert await adi.execute_command("GET foo") == "bar2"

    # Roman is a CTO, he has his own private space
    await admin.execute_command("ACL SETUSER roman NAMESPACE:ns2 ON >roman_pass +@all ~*")

    roman = df_server.client()
    assert await roman.execute_command("AUTH roman roman_pass") == "OK"
    assert await roman.execute_command("GET foo") is None

    # An unrelated update must preserve the namespace for both existing and new connections.
    client_id = await adi.client_id()
    await admin.execute_command("ACL SETUSER adi +get")
    async with df_server.client(username="adi", password="adi_pass") as fresh:
        assert await fresh.get("foo") == "bar2"
    await admin.execute_command("ACL SETUSER adi NAMESPACE:ns1")
    assert await adi.client_id() == client_id

    async def move_adi(client, namespace):
        old_id = await client.client_id()
        await admin.execute_command(f"ACL SETUSER adi NAMESPACE:{namespace}")

        await wait_for_client_disconnect(admin, old_id)

    await move_adi(adi, "ns2")
    async with df_server.client(username="adi", password="adi_pass") as moved:
        assert await moved.get("foo") is None
        await move_adi(moved, "")
    async with df_server.client(username="adi", password="adi_pass") as restored:
        assert await restored.get("foo") == "admin"


async def test_default_user_bug(df_server):
    client = df_server.client()

    await client.execute_command("ACL SETUSER default -@all")
    await client.aclose()

    client = df_server.client()

    with pytest.raises(redis.exceptions.ResponseError):
        await client.execute_command("SET foo bar")


async def test_auth_resp3_bug(df_factory):
    df = df_factory.create()
    df.start()

    client = aioredis.Redis(port=df.port, protocol=3, decode_responses=True)

    await client.execute_command("ACL SETUSER kostas +@all ON >tmp")
    res = await client.execute_command("HELLO 3 AUTH kostas tmp")
    assert res["server"] == "redis"
    assert res["version"] == "7.4.0"
    assert res["proto"] == 3
    assert res["mode"] == "standalone"
    assert res["role"] == "master"
    assert res["id"] == 1


async def test_acl_pub_sub_auth(df_factory):
    df = df_factory.create()
    df.start()
    client = df.client()
    await client.execute_command("ACL SETUSER kostas on >tmp +subscribe +psubscribe &f*o &bar")
    assert await client.execute_command("AUTH kostas tmp") == "OK"

    res = await client.execute_command("SUBSCRIBE bar")
    assert res == ["subscribe", "bar", 1]

    res = await client.execute_command("SUBSCRIBE foo")
    assert res == ["subscribe", "foo", 2]

    with pytest.raises(redis.exceptions.NoPermissionError):
        res = await client.execute_command("SUBSCRIBE my_channel")

    # PSUBSCRIBE only matches pure literals, no asterisks
    with pytest.raises(redis.exceptions.NoPermissionError):
        res = await client.execute_command("PSUBSCRIBE foo")

    # my_channel is not in our list so the command should fail
    with pytest.raises(redis.exceptions.NoPermissionError):
        res = await client.execute_command("PSUBSCRIBE bar my_channel")

    res = await client.execute_command("PSUBSCRIBE bar")
    assert res == ["psubscribe", "bar", 3]


@pytest.mark.parametrize(
    "initial_write, command",
    [
        ("+@write", "ACL SETUSER alice NAMESPACE:ns2 -@write"),
        ("-@write", "ACL SETUSER alice NAMESPACE:ns2 +@write"),
        ("+@write", "ACL SETUSER alice NAMESPACE:ns2"),
        ("+@write", "ACL DELUSER alice"),
        ("-@write", "ACL LOAD"),
    ],
)
@dfly_args(
    {
        "proactor_threads": 1,
        "enable_resp_io_loop_v2": "true",
        "enable_pipeline_squashing_v2": "false",
    }
)
async def test_acl_blocks_queued_write_on_eviction(df_server, tmp_dir, initial_write, command):
    from redis.asyncio.retry import Retry
    from redis.backoff import NoBackoff

    admin = df_server.client()
    await admin.execute_command(f"ACL SETUSER alice ON >pass +@all {initial_write} ~* allchannels")
    await admin.set("foo", "before")

    if command == "ACL LOAD":
        # Move Alice to ns2 in the ACL file so LOAD evicts her before streaming new rules.
        acl = create_temp_file("user alice on >pass NAMESPACE:ns2 ~* +@all\n", tmp_dir)
        await admin.execute_command("CONFIG", "SET", "aclfile", acl)

    alice = df_server.client(username="alice", password="pass", retry=Retry(NoBackoff(), 0))
    old_id = await alice.client_id()

    async with alice.pipeline(transaction=False) as pipe:
        pipe.execute_command(*command.split())
        pipe.set("foo", "unexpected")
        try:
            await pipe.execute(raise_on_error=False)
        except redis.exceptions.ConnectionError:
            # Eviction can close the socket before the replies arrive.
            pass

    await wait_for_client_disconnect(admin, old_id)
    assert await admin.get("foo") == "before"


async def test_acl_channel_reset_keeps_unsubscribed_client(df_server):
    admin = df_server.client()
    await admin.execute_command("ACL SETUSER alice ON >pass +@all ~* &news")
    alice = df_server.client(username="alice", password="pass")
    old_id = await alice.client_id()

    # Resetting channels shouldn't evict an unsubscribed client,
    # but the queued SET must still see -@write.
    async with alice.pipeline(transaction=False) as pipe:
        pipe.execute_command("ACL SETUSER alice resetchannels &news -@write")
        pipe.set("foo", "unexpected")
        replies = await pipe.execute(raise_on_error=False)

    assert replies[0] == "OK"
    assert isinstance(replies[1], redis.exceptions.NoPermissionError)
    assert await alice.client_id() == old_id
    assert await admin.get("foo") is None


@pytest.mark.parametrize("rules", ["resetchannels", "resetchannels &other"])
async def test_acl_revoke_pub_sub_while_subscribed(df_factory, rules):
    df = df_factory.create()
    df.start()
    publisher = df.client()

    async def publish_worker(client):
        logging.debug("Starting publish_worker")
        for i in range(10):
            logging.debug(f"publisher iteration: {i}")
            await client.publish("channel", f"message{i}")

    async def subscribe_worker(channel: aioredis.client.PubSub):
        logging.debug("Starting subscribe_worker")
        total_msgs = 0
        async with async_timeout.timeout(10):
            while total_msgs != 10:
                try:
                    res = await channel.get_message(ignore_subscribe_messages=True, timeout=5)
                    if res is None:
                        await asyncio.sleep(0.01)
                        continue
                    assert res["data"] == f"message{total_msgs}"
                    logging.debug(f"subscriber iteration: {total_msgs}")
                    total_msgs = total_msgs + 1
                except asyncio.TimeoutError:
                    pass

    await publisher.execute_command("ACL SETUSER kostas >tmp ON +@slow +SUBSCRIBE allchannels")

    subscriber = aioredis.Redis(
        username="kostas", password="tmp", port=df.port, decode_responses=True
    )
    subscriber_obj = subscriber.pubsub()
    await subscriber_obj.subscribe("channel")

    # There's a rare timing issue if we don't wait here, but given the weak guarantees of Pub/Sub,
    # that's probably OK.
    await asyncio.sleep(1)

    subscribe_task = asyncio.create_task(subscribe_worker(subscriber_obj))
    await publish_worker(publisher)
    await subscribe_task

    subscribe_task = asyncio.create_task(subscribe_worker(subscriber_obj))
    # Already subscribed, we should still be able to receive messages on channel
    # We should not be able to unsubscribe
    await publisher.execute_command("ACL SETUSER kostas -SUBSCRIBE -UNSUBSCRIBE")
    await publish_worker(publisher)
    await subscribe_task
    # unsubscribe is not marked async and it's such a mess that it throws the error
    # once we try to resubscribe. Instead I use the raw execute command to check that
    # permission changes work
    with pytest.raises(redis.exceptions.NoPermissionError):
        await subscriber.execute_command("UNSUBSCRIBE channel")

    await publisher.execute_command("ACL SETUSER kostas +SUBSCRIBE +UNSUBSCRIBE")

    subscribe_task = asyncio.create_task(subscribe_worker(subscriber_obj))
    await publisher.execute_command(f"ACL SETUSER kostas {rules}")
    await publish_worker(publisher)
    with pytest.raises((redis.exceptions.ConnectionError, redis.exceptions.NoPermissionError)):
        await subscribe_task


async def open_as_kostas(df_server, admin, *commands):
    """Send the commands as kostas and return the connection, subscribed, blocked or in MULTI."""
    await admin.execute_command("ACL SETUSER kostas ON >pass ~* &* +@all")
    client = df_server.client(
        username="kostas", password="pass", single_connection_client=True, protocol=2
    )
    await client.ping()
    conn = client.connection
    for command in commands:
        await conn.send_command(command)
        if command.startswith("BLPOP"):
            async for info, breaker in info_tick_timer(admin, "clients"):
                with breaker:
                    assert info["blocked_clients"] == 1
        else:
            await conn.read_response()
    return conn


PUBSUB = ["PSUBSCRIBE news*", "SSUBSCRIBE news"]
RESETS = ["resetchannels", "resetchannels &other"]


@pytest.mark.parametrize(
    "command,change",
    [(c, f"ACL SETUSER kostas {r}") for c in PUBSUB for r in RESETS]
    + [(c, "ACL DELUSER kostas") for c in PUBSUB + ["BLPOP queue 0"]],
)
async def test_acl_change_evicts_open_connection(df_server, command, change):
    admin = df_server.client()
    conn = await open_as_kostas(df_server, admin, command)
    await admin.execute_command(change)

    # A surviving connection times out and returns None, which fails the test.
    with pytest.raises(redis.exceptions.ConnectionError):
        await conn.read_response(timeout=5)


@pytest.mark.parametrize("rules", ["resetkeys", "off"])
async def test_acl_change_keeps_blocked_command(df_server, rules):
    admin = df_server.client()
    conn = await open_as_kostas(df_server, admin, "BLPOP queue 0")
    await admin.execute_command(f"ACL SETUSER kostas {rules}")

    # The command was checked before it blocked, so it still gets the value.
    await admin.rpush("queue", "job")
    assert await conn.read_response(timeout=5) == ["queue", "job"]


@pytest.mark.parametrize("rules", ["-get", "resetkeys"])
async def test_acl_change_keeps_queued_commands(df_server, rules):
    admin = df_server.client()
    await admin.set("foo", "bar")
    conn = await open_as_kostas(df_server, admin, "MULTI", "GET foo")
    await admin.execute_command(f"ACL SETUSER kostas {rules}")

    # The queued GET was checked when it was queued; a new one is refused.
    await conn.send_command("EXEC")
    assert await conn.read_response(timeout=5) == ["bar"]
    with pytest.raises(redis.exceptions.NoPermissionError):
        await conn.send_command("GET foo")
        await conn.read_response(timeout=5)


async def test_acl_select(async_client):
    await async_client.execute_command("ACL SETUSER kostas on >tmp +@all $1 ~*")
    assert await async_client.execute_command("AUTH kostas tmp") == "OK"

    res = await async_client.execute_command("SET foo bar")
    assert res == "OK"

    with pytest.raises(redis.exceptions.NoPermissionError):
        await async_client.execute_command("SELECT 0")

    with pytest.raises(redis.exceptions.NoPermissionError):
        await async_client.execute_command("MOVE foo 2")

    res = await async_client.client_list()
    assert res[0]["db"] == "1"


async def test_admin_subcommands_over_connection(df_server):
    admin = df_server.client()
    await admin.execute_command("ACL SETUSER mem-reader ON >p ~* +@read")
    await admin.execute_command("ACL SETUSER non-admin ON >p ~* +@all -@admin -@dangerous")

    # One pipelined batch: MEMORY USAGE and MEMORY DEFRAGMENT resolve to the same command.
    reader = df_server.client(username="mem-reader", password="p")
    pipe = reader.pipeline(transaction=False)
    pipe.execute_command("MEMORY USAGE k")
    pipe.execute_command("MEMORY DEFRAGMENT")
    res = await pipe.execute(raise_on_error=False)
    assert res[0] is None
    assert isinstance(res[1], redis.exceptions.NoPermissionError)

    # Client libraries send CLIENT SETNAME on connect; it must stay allowed.
    client = df_server.client(username="non-admin", password="p", client_name="lib")
    assert await client.client_getname() == "lib"
    with pytest.raises(redis.exceptions.NoPermissionError):
        await client.client_list()
    log = await admin.execute_command("ACL LOG")
    assert {"MEMORY DEFRAGMENT", "CLIENT LIST"} <= {entry["object"] for entry in log}


@dfly_args({"proactor_threads": 2, "memcached_port": 11211})
async def test_acl_setuser_updates_memcached_connections(df_server):
    admin = df_server.client()
    await admin.set("foo", "bar")

    # A raw socket keeps one connection throughout; pymemcache reconnects after any error.
    reader, writer = await asyncio.open_connection("127.0.0.1", df_server.mc_port)

    async def mc_get_allowed():
        writer.write(b"get foo\r\n")
        await writer.drain()
        line = await reader.readline()
        if line.startswith(b"VALUE"):
            assert await reader.readline() == b"bar\r\n"
            assert await reader.readline() == b"END\r\n"
            return True
        assert b"ERROR" in line, line
        return False

    assert await mc_get_allowed()

    # Updates reach open connections asynchronously after the reply.
    async def wait_for(allowed):
        for _ in range(100):
            if await mc_get_allowed() == allowed:
                return
            await asyncio.sleep(0.05)
        assert False, f"memcached GET allowed != {allowed}"

    await admin.execute_command("ACL SETUSER default -@read")
    await wait_for(False)

    # Re-granting allchannels in the same command shouldn't evict the connection.
    await admin.execute_command("ACL SETUSER default +@read resetchannels allchannels")
    await wait_for(True)

    # Memcached connections have no pub/sub subscriptions, so resetchannels shouldn't evict them.
    await admin.execute_command("ACL SETUSER default resetchannels -@read")
    await wait_for(False)
    writer.close()
