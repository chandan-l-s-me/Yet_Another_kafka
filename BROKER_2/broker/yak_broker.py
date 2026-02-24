from fastapi import FastAPI, Request, HTTPException
import requests, threading, time, sys
from broker.leader_election import try_become_leader, renew_lease, get_current_leader
from broker.storage import append_message, read_all
from common.config import BROKER_1, BROKER_2, LEASE_TTL

app = FastAPI()
ROLE = None
BROKER_IP = None

FOLLOWER_URL = f"http://{BROKER_2}:8000/internal/replicate"


@app.post("/produce")
async def produce(req: Request):
    """
    Producer sends data to the current leader.
    """
    data = await req.json()
    leader = get_current_leader()

    if leader != BROKER_IP:
        raise HTTPException(status_code=403, detail="Not the leader")

    # Save message locally
    append_message(data)

    # Replicate to follower
    try:
        requests.post(FOLLOWER_URL, json=data, timeout=3)
    except Exception:
        print("[WARN] Follower unreachable")

    print(f"[LEADER] Message committed: {data}")
    return {"status": "ok", "leader": BROKER_IP, "data": data}


@app.post("/internal/replicate")
async def replicate(req: Request):
    """
    Follower receives replicated data from leader.
    """
    data = await req.json()
    append_message(data)
    print(f"[FOLLOWER] Replicated message: {data}")
    return {"ack": True}


@app.get("/consume")
async def consume():
    """
    Consumers pull all committed messages.
    """
    messages = read_all()
    return {"messages": messages}


def lease_heartbeat():
    """
    Leader periodically renews lease in Redis before TTL expires.
    """
    while True:
        if ROLE == "leader":
            renew_lease(BROKER_IP)
        # renew every 3 seconds if TTL=10 → prevents lease expiry
        time.sleep(max(1, LEASE_TTL * 0.3))


def follower_monitor():
    """
    Follower monitors Redis for lost leader and takes over if lease expires.
    """
    while True:
        leader = get_current_leader()
        if not leader:
            success = try_become_leader(BROKER_IP)
            if success:
                global ROLE
                ROLE = "leader"
                print(f"[PROMOTION] {BROKER_IP} is now Leader!")
                # start lease renewal as soon as promoted
                threading.Thread(target=lease_heartbeat, daemon=True).start()
        time.sleep(max(1, LEASE_TTL * 0.6))


def start(role, ip):
    """
    Initializes the broker role and starts background threads.
    """
    global ROLE, BROKER_IP
    ROLE, BROKER_IP = role, ip

    print(f"Starting {ROLE.upper()} broker at {BROKER_IP}")

    if role == "leader":
        try_become_leader(ip)
        threading.Thread(target=lease_heartbeat, daemon=True).start()
    elif role == "follower":
        threading.Thread(target=follower_monitor, daemon=True).start()


if __name__ == "__main__":
    import uvicorn
    if len(sys.argv) < 3:
        print("Usage: python -m broker.yak_broker <role> <ip>")
        sys.exit(1)

    role, ip = sys.argv[1], sys.argv[2]
    start(role, ip)
    uvicorn.run(app, host="0.0.0.0", port=8000)
