import asyncio

from vigie.heartbeat import Heartbeat


async def test_pushes_only_after_activity(respx_mock):
    route = respx_mock.get("https://kuma/push/x").respond(200)
    hb = Heartbeat("https://kuma/push/x", every_s=0.01)
    task = asyncio.create_task(hb.run())
    await asyncio.sleep(0.05)
    assert route.call_count == 0
    hb.beat()
    await asyncio.sleep(0.05)
    task.cancel()
    assert route.call_count == 1


async def test_kuma_down_does_not_raise(respx_mock):
    respx_mock.get("https://kuma/push/x").respond(503)
    hb = Heartbeat("https://kuma/push/x", every_s=0.01)
    hb.beat()
    task = asyncio.create_task(hb.run())
    await asyncio.sleep(0.05)
    assert not task.done()
    task.cancel()


async def test_no_url_is_noop():
    hb = Heartbeat(None, every_s=0.01)
    hb.beat()
    task = asyncio.create_task(hb.run())
    await asyncio.sleep(0.03)
    assert not task.done()
    task.cancel()
