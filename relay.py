import asyncio
import json
import websockets

# host_id -> host websocket
hosts = {}
# host_id -> set of viewer websockets
viewers = {}

async def handler(websocket):
    role = None
    host_id = None
    try:
        # First message must declare role: {"role": "host", "id": "..."} or {"role": "viewer", "id": "..."}
        first_msg = await websocket.recv()
        data = json.loads(first_msg)
        role = data.get("role")
        host_id = data.get("id")

        if not host_id:
            await websocket.close()
            return

        if role == "host":
            hosts[host_id] = websocket
            viewers.setdefault(host_id, set())
            print(f"Host registered: {host_id}")

            async for message in websocket:
                # Forward frames to all viewers of this host
                dead = set()
                for v in viewers.get(host_id, set()):
                    try:
                        await v.send(message)
                    except websockets.exceptions.ConnectionClosed:
                        dead.add(v)
                viewers[host_id] -= dead

        elif role == "viewer":
            if host_id not in hosts:
                await websocket.send(json.dumps({"type": "error", "message": "Host not online"}))
                await websocket.close()
                return

            viewers.setdefault(host_id, set()).add(websocket)
            print(f"Viewer connected to host: {host_id}")

            async for message in websocket:
                # Forward control commands to the host
                host_ws = hosts.get(host_id)
                if host_ws:
                    try:
                        await host_ws.send(message)
                    except websockets.exceptions.ConnectionClosed:
                        pass

    except websockets.exceptions.ConnectionClosed:
        pass
    finally:
        if role == "host" and host_id in hosts:
            del hosts[host_id]
            print(f"Host disconnected: {host_id}")
        elif role == "viewer" and host_id in viewers:
            viewers[host_id].discard(websocket)


async def main():
    import os
    port = int(os.environ.get("PORT", 8765))
    async with websockets.serve(handler, "0.0.0.0", port):
        print(f"Relay running on port {port}")
        await asyncio.Future()


if __name__ == "__main__":
    asyncio.run(main())