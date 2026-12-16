# agentcore-session-pool

把 Amazon Bedrock AgentCore Runtime 的 session 當成資料庫連線池來管理：請求進來時借一個閒置的 session，用完歸還。這樣可以避開每個新 session 約 1.6 秒的冷啟動，也不會讓閒置的 session 佔滿帳號名額。

> **只適用於無狀態的 agent。** 同一台 microVM 會輪流服務不同使用者，agent 不能在記憶體或檔案系統留下任何使用者的資料。這是刻意的取捨：用一人一台的隔離，換取延遲與名額。受監管的產業請先確認能接受。

## 為什麼需要

AgentCore Runtime 為每個 `runtimeSessionId` 開一台專屬的 microVM。一般的 2C 應用會讓每個新對話使用新的 session ID，因此會遇到兩個問題：

1. **每個新對話都要冷啟動。** 開一台新的 microVM，用戶端要多等約 1.6 秒；即使 agent 什麼都不做也一樣。
2. **閒置的 session 會佔滿名額。** 對話結束後，session 預設還會存活 15 分鐘（idle timeout 900 秒），這段時間都佔著帳號的 active session 名額（us-east-1、us-west-2 是 5,000，其他區域是 2,500）。名額用完後，新 session 會立刻收到 `ServiceQuotaExceededException`，不會排隊；boto3 的 standard 重試也不會處理這個錯誤。

session 池讓請求重複使用還活著的 session。需要的 session 數取決於「同時在處理的請求數」，而不是「過去 15 分鐘內有多少對話」。

## 實測結果

測試環境：ap-northeast-1、Runtime platform V2，用戶端在台灣，2026-12-15。測試用的 agent 不呼叫模型，收到請求直接回傳，所以量到的都是平台本身的開銷。

**冷啟動對照**（兩種模式各 200 個請求，併發 10）

| | 冷啟動比例 | 額外延遲 p50 | p95 | p99 | 用到的 session 數 |
| --- | --- | --- | --- | --- | --- |
| 不用池（每個請求用新的 session） | 100% | 1,601 ms | 2,009 ms | 2,359 ms | 200 |
| 用池（重複使用的請求） | 0% | 203 ms | 275 ms | 297 ms | 10 |

額外延遲 = 用戶端等待時間 − agent 處理時間，其中包含台灣到東京的網路往返。平台端的 CloudWatch `OverheadLatency` 中位數：新 session 約 1,400–1,500 ms，重複使用的 session 67 ms。

**名額情境**（帳號上限 2,500 個 active session）

| | 結果 |
| --- | --- |
| 不用池 | 以每秒約 22 個持續開新 session，第 2,501 個開始被拒絕，約 170 ms 就回應 `ServiceQuotaExceededException` |
| 用池 | 同樣 2,553 個請求只用了 16 個 session，全部成功，重複使用率 99.4%，假熱 0 次 |

其他觀察：

- 名額滿的時候，已經存在的 session 照常可用。
- 帳號從 0 填到 2,500 個 session 的過程中，新 session 的啟動時間沒有變慢（每 500 個一段，p50 從 1,576 ms 到 1,523 ms）。
- 接上 LLM 之後，1.4 秒在總延遲裡的佔比會變小，但仍會直接加在首字時間（time to first token）上。

## 安裝

需要 Python 3.11 以上。

```bash
pip install "agentcore-session-pool[aws]"   # 含 boto3，使用內建的 BotoRuntime
pip install agentcore-session-pool          # 只裝核心（依賴 PyYAML），自己實作 RuntimeClient
```

## 用法

### 呼叫端

```python
import json

import boto3
from agentcore_session_pool import BotoRuntime, SessionPool, load_config
from botocore.config import Config

cfg = load_config("config.yaml")
pool = SessionPool(cfg, BotoRuntime(cfg.runtime.arn, cfg.runtime.region, cfg.runtime.qualifier))

client = boto3.client(
    "bedrock-agentcore",
    region_name=cfg.runtime.region,
    config=Config(max_pool_connections=64),  # 預設只有 10 條連線，要不小於同時的請求數
)


def ask(prompt: str) -> dict:
    with pool.session() as s:  # 借一個 session，離開區塊時自動歸還
        resp = client.invoke_agent_runtime(
            agentRuntimeArn=cfg.runtime.arn,
            qualifier=cfg.runtime.qualifier,
            runtimeSessionId=s.id,
            payload=json.dumps({"prompt": prompt}).encode(),
        )
        body = json.loads(resp["response"].read())
        s.report(cold=body.get("cold_start"))  # 回報 agent 端的冷啟動旗標，用來偵測假熱
        return body
```

`BotoRuntime` 只負責池自己要做的事：讀取 runtime 的逾時設定、保溫用的 ping、停止 session；呼叫 agent 用你自己的 client。它的連線設定預設沿用 boto3（連線與讀取逾時各 60 秒），要調整就傳入 `config`：

```python
runtime = BotoRuntime(
    cfg.runtime.arn,
    cfg.runtime.region,
    cfg.runtime.qualifier,
    config=Config(connect_timeout=5, read_timeout=30, retries={"mode": "standard"}),
)
```

區塊內拋出例外時，這個 session 會被視為狀態不明，不會再借給別人。

不需要另外啟動背景工作：逾時租約的收回、已被 AWS 回收的 session 的清理，都由借出時順便處理。`StopRuntimeSession` 在池自己的背景執行緒裡執行，不會拖慢歸還。

其他操作：

```python
# 池滿、有人在等時通知（最多每秒一次）
pool.on_saturated(lambda state: alert(state))

# 部署新版 runtime 後呼叫：現有的 session 不再借出，並等它們停掉（最多 30 秒）
pool.flush()

# 指標：reuse_rate、false_warm、saturation、rate_limited 等
pool.snapshot()

# 程式結束前：等背景的 StopRuntimeSession 做完
pool.join(timeout=10)
```

### 保溫（選用）

流量稀疏、或已知尖峰快到時，可以用 `keep_warm` 讓幾個 session 一直活著。這需要一個定時執行的 `Keeper`，因為沒有流量時池不會被呼叫：

```python
from agentcore_session_pool import Keeper

Keeper(pool).start()  # 背景執行緒，每 5 秒 ping 快逾時的 session、補足 min_free
```

沒開保溫時不需要 `Keeper`。

### Agent 端

在 agent 裡用 `warm_guard` 回報這台 microVM 是不是第一次被呼叫。重複使用的 session 卻回報冷啟動，代表池借出了一個其實已被回收的 session（假熱），會計入 `false_warm`。

```python
from agentcore_session_pool.agent import warm_guard


@app.entrypoint
def invoke(payload):
    cold = warm_guard.first_call()
    if payload.get("action") == "ping":  # 只有開了保溫才會收到：不要呼叫模型
        return {"ok": True, "cold_start": cold}
    result = run_agent(payload["prompt"])
    return {**result, "cold_start": cold}
```

## 設定

最小的設定檔：

```yaml
runtime:
  arn: arn:aws:bedrock-agentcore:ap-northeast-1:123456789012:runtime/my-agent
  region: ap-northeast-1
pool:
  capacity: 100
```

每個欄位都附說明的完整範例是 repo 根目錄的 `config.example.yaml`。也可以用 `from_dict()` 直接從 dict 建立設定。常用欄位：

| 設定 | 預設 | 說明 |
| --- | --- | --- |
| `pool.capacity` | 100 | 池最多同時持有的 session 數，正在停止、還沒停完的也算在內。這是上限，不是常駐數量：實際存活數會隨流量在 0 到 `capacity` 之間浮動 |
| `pool.acquire_timeout_s` | 2.0 | 全部借出時，最多等多久 |
| `pool.on_exhausted` | `error` | 等不到時：`error` 拋出 `PoolExhausted`；`overflow` 改開一個不受池管理的 session，用完即停掉 |
| `pool.lease_ttl_s` | 120 | 租約長度，要大於最長的單次請求；串流請求期間用 `renew()` 續約 |
| `pool.max_new_sessions_per_s` | 20 | 池每秒最多開幾個新 session。AgentCore 每個帳號每秒只能開 25 個，所有 endpoint 和 process 共用；額度用完時，呼叫端改等別人歸還，或等下一個名額。`null` 為不限制。記憶體 store 是每個 process 各算各的；跨 process 共用的 store 則是所有 process 合計。overflow 與 store 連不上時開的 session 不受這個限制 |
| `pool.new_session_burst` | 5 | 閒置一陣子後，最多可以連開幾個新 session，之後回到每秒上限。任一秒內最多開 `max_new_sessions_per_s + new_session_burst - 1` 個，預設值是 24 個 |
| `pool.max_waiters` | 不限 | 同時等待的呼叫數上限，超過就立刻依 `on_exhausted` 處理；`0` 為完全不等待 |
| `session.idle_timeout_s`、`max_lifetime_s` | `auto` | `auto` 會呼叫 `GetAgentRuntime` 讀取 runtime 的設定，兩邊不會不一致 |
| `session.safety_margin_s` | 60 | 離 idle 逾時不到這個秒數的 session 不借出 |
| `session.lifetime_margin_s` | 600 | 離最長存活時間不到這個秒數的 session 不借出 |
| `keep_warm.min_free` | 0 | 保溫：至少維持幾個可借的 session。**這是唯一會增加費用的功能**，預設關閉；可以用 `schedule` 只在已知尖峰前開啟 |

## 行為

| 情況 | 動作 |
| --- | --- |
| 有可借的 session | 借出最近歸還的那個（LIFO） |
| 沒有可借的，未達 `capacity` | 開一個新的（這次會冷啟動，之後就能重複使用） |
| 沒有可借的，新 session 的額度用完 | 等待歸還，或等下一個名額，最多 `acquire_timeout_s` 秒 |
| 沒有可借的，已達 `capacity` | 等待歸還，最多 `acquire_timeout_s` 秒；逾時就拋出 `PoolExhausted` 或改開 overflow session |
| 等待的呼叫已達 `max_waiters` | 不等待，直接拋出 `PoolExhausted` 或改開 overflow session |
| 快到 idle 逾時或最長存活時間 | 不借出，留給 runtime 回收 |
| 借了沒還（持有者當掉） | 租約到期後的下一次借出時停掉這個 session，不再借給別人，因為原請求可能還在跑 |
| 要停掉的 session 還沒停成功 | 它在 AWS 那邊還活著，所以繼續算在 `capacity` 內；每 30 秒重試一次，滿 idle 逾時後放棄，交給 runtime 自己回收 |
| 過期的持有者回來歸還或續約 | 以 fencing token 拒絕 |
| 重複使用的 session 回報冷啟動 | 計入 `false_warm`（假熱） |
| Store 連不上 | 直接給一個新的 session ID，池不會變成單點故障 |

縮容不需要另外的演算法：LIFO 讓流量集中在少數幾個 session 上，多出來的 session 會自然閒置到逾時，由 AWS 回收。

## 目前的限制

這是 0.1 版（Alpha），請先在非正式環境評估。

- **只有記憶體 store。** 每個 process 有自己的池，`capacity` 和 `max_new_sessions_per_s` 都是每個 process 各自計算：所有 instance 加起來，session 數要低於帳號名額，每秒新 session 數要低於 25。跨 instance 共用的 Redis／DynamoDB store 還沒有實作；要用其他儲存，可以自行實作 `SessionStore` Protocol。在 AWS Lambda 上，每個執行環境一次只處理一個請求，所以各自的池最多只有 1 個 session，要等共用的 store 才能發揮完整效果。
- **每秒上限只計算池自己新開的 session。** 借出的 session 如果其實已經被回收（假熱），AWS 會重新啟動 microVM，這不在計算內。
- **prefork 伺服器**（例如 gunicorn `--preload`）：fork 出來的子 process 會從空的池開始，fork 之前的 session 留給父 process 使用。`Keeper` 要在 fork 之後才啟動。
- **「實測結果」的數字不是用 `BotoRuntime` 量的**，而是另一份介面相同的實作。`BotoRuntime` 本身的每個操作已經對真實的 runtime 驗證過（2026-12-15，ap-northeast-1，Runtime V2）：讀取逾時設定、ping（新 session 回報冷啟動，同一個 session 第二次不是）、停止（停止後再 ping 是新的 microVM）、池的借還與 `flush`、Keeper 預先開 session。對已經不在的 session 呼叫停止，AWS 回 404，視為已停止；runtime 或 endpoint 名稱打錯時也是 404，但訊息不同，會當成錯誤，由池記錄原因並重試。
- **還沒驗證**：同一個 session 能不能先後被不同的使用者身分（JWT、`runtimeUserId`）呼叫。對啟用使用者層級授權的 runtime，這決定了能不能使用。
- 還沒有 async API，也還沒有 CloudWatch EMF、OpenTelemetry 的指標輸出。

## 開發

```bash
pip install -e ".[dev]"
pytest --cov
ruff check . && ruff format --check .
mypy
```
