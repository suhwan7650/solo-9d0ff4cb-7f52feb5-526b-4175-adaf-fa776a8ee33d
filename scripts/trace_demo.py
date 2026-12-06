"""命令行试跑辅助：调用运行中的演练台 API，打印逐拍过程。

用法：python3 scripts/trace_demo.py <base_url>
"""
import json
import sys
import urllib.request

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8000"


def call(method, path, body=None):
    req = urllib.request.Request(
        BASE + path,
        method=method,
        data=json.dumps(body).encode() if body is not None else None,
        headers={"Content-Type": "application/json"},
    )
    with urllib.request.urlopen(req) as resp:
        return json.load(resp)


def dump(st, title):
    print(f"\n########## {title} ##########")
    print("最终状态:", st["status"], "| 时钟拍:", st["time"],
          "| 累计等待拍:", st["total_wait_ticks"],
          "| 阻塞拍:", st["blocked_ticks"])
    if st.get("reason"):
        print("原因/建议:", st["reason"])
    print("最低就绪:", min(s["serving"] for s in st["steps"]),
          " 最大占用:", max(s["occupancy"] for s in st["steps"]))
    print("\n时钟 占用   就绪 启动 退出 已建新版 连等 状态     事件")
    for s in st["steps"]:
        ev = "；".join(s["events"])
        row = (
            f"t={s['tick']:>2}  {s['occupancy']:>2}/{s['quota']:<2} "
            f"{s['serving']:>3}  {s['starting']:>3}  {s['terminating']:>3}   "
            f"{s['new_created']:>3}     {s['wait_consecutive']:>3}  "
            f"{s['status']:<7} {ev}"
        )
        print(row)


def scenario_one():
    """等待名额释放：1 个 surge 名额，退出耗时 3 拍。"""
    st = call("POST", "/api/simulations", {
        "replicas": 4, "min_ready": 3, "quota": 5,
        "startup": 1, "shutdown": 3,
    })
    sid = st["id"]
    st = call("POST", f"/api/simulations/{sid}/run", {})
    dump(st, "场景一：等待名额释放（4 副本 / 下限 3 / 配额 5 / 启动1 / 退出3）")
    return sid


def scenario_two():
    """走不下去 -> 扩额续跑：配额=副本数且 min_ready=副本数。"""
    st = call("POST", "/api/simulations", {
        "replicas": 4, "min_ready": 4, "quota": 4,
        "startup": 2, "shutdown": 2,
    })
    sid = st["id"]
    st = call("POST", f"/api/simulations/{sid}/steps")   # 第 1 拍即卡死
    print("\n########## 场景二：走不下去 -> 扩额续跑 ##########")
    print(">>> 第 1 拍后状态:", st["status"], "| 原因:", st["reason"])

    st = call("POST", f"/api/simulations/{sid}/quota", {"quota": 5})
    print(">>> 扩额到 5 后状态:", st["status"])

    st = call("POST", f"/api/simulations/{sid}/run", {})
    print(">>> 自动续跑结果:", st["status"], "| 总时钟拍:", st["time"],
          "| 累计等待拍:", st["total_wait_ticks"])
    print(">>> 全程最低就绪:", min(s["serving"] for s in st["steps"]), "(下限 4)")
    print(">>> 末拍 Pod:", [(p["pod_id"], p["phase"]) for p in st["steps"][-1]["pods"]])
    return sid


if __name__ == "__main__":
    scenario_one()
    scenario_two()
