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
pip install "agentcore-session-pool[aws]"         # 含 boto3，使用內建的 BotoRuntime
pip install "agentcore-session-pool[aws,redis]"   # 再加上 Redis：多個 process 共用一個池
pip install "agentcore-session-pool[aws,dynamodb]"  # 或用 DynamoDB 共用一個池（不需要 VPC）
pip install "agentcore-session-pool[aws,postgres]" "psycopg[binary]"  # 或用已經在跑的 PostgreSQL
pip install "agentcore-session-pool[aws,otel]"    # 再加上 OpenTelemetry 的指標輸出
pip install agentcore-session-pool                # 只裝核心（依賴 PyYAML），自己實作 RuntimeClient
```

## 用法

### 呼叫端

```python
import json

import boto3
from agentcore_session_pool import BotoRuntime, SessionPool, load_config
from botocore.config import Config

cfg = load_config("config.yaml")
pool = SessionPool(cfg, BotoRuntime.from_config(cfg.runtime))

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

`BotoRuntime` 只負責池自己要做的事：讀取 runtime 的逾時設定、保溫用的 ping、停止 session；呼叫 agent 用你自己的 client。`BotoRuntime.from_config(cfg.runtime)` 讀設定檔的 `runtime` 區段；也可以直接 `BotoRuntime(arn, region=..., qualifier=...)`，`region` 沒給時用 ARN 裡的 region，要用特定的 profile 或憑證就傳入 `session=`（boto3 Session）。它的連線設定預設沿用 boto3（連線與讀取逾時各 60 秒），要調整就傳入 `config`：

```python
runtime = BotoRuntime.from_config(
    cfg.runtime,
    config=Config(connect_timeout=5, read_timeout=30, retries={"mode": "standard"}),
)
```

區塊內拋出例外時，這個 session 會被視為狀態不明，不會再借給別人。

#### 在 asyncio 裡呼叫（FastAPI、aiohttp 等）

同一個 `pool.session()` 也可以用 `async with`。等 session 時不會卡住 event loop，同一個 process 裡的其他請求照常進行：

```python
async def ask(prompt: str) -> dict:
    async with pool.session() as s:
        body = await call_agent(s.id, prompt)  # 你自己的 async 呼叫，例如 aioboto3
        await s.report_async(cold=body.get("cold_start"))
        return body
```

- 也有 `await pool.acquire_async()`、`await pool.release_async(lease)`、`await s.renew_async()`、`await s.report_async(...)`。`pool.state()`、`pool.flush()` 沒有 async 版本，在 coroutine 裡呼叫會卡住 event loop 一次 store 往返。
- 請求被取消時（例如用戶端斷線），那個 session 和拋出例外一樣不再借出。還在等 session 時就被取消的話，等到的 session 會還回池裡，不論它是在取消之前還是之後到的。
- `contextvars`（例如 trace 或 request ID）會帶進池的操作裡。
- 每個 `pool.session()` 只能同時用在一個區塊；重複進入會拋 `RuntimeError`。
- 做法：每個 async 呼叫在自己的執行緒上執行池的同步操作，和同步呼叫端一樣，一個在等的呼叫佔一個執行緒。不用 event loop 的預設 executor，因為那是應用程式自己的，執行緒不多，等待中的呼叫會把它佔滿。
- **同時在等的呼叫有上限。** process 能開的執行緒有限（macOS 約 4,000 條，Lambda 約 1,000 條，容器可能更少）：開不了執行緒時，借用會拋 `RuntimeError`，什麼都不會借走；歸還則改在 event loop 上直接做，不會掉。實測 6,000 個呼叫同時搶 20 個 session，1,885 個拿到 `RuntimeError`，池沒有漏掉任何 session。用 `pool.max_waiters` 限制同時等待的數量，超過的立刻得到 `PoolExhausted`。
- **用 Redis 時**，同一個 process 裡在等的呼叫輪流問 Redis：同一時間只有一個在問，其他的在本機等，有 session 還回來時一個叫一個馬上去借。所以等待的呼叫再多，對 Redis 的請求也幾乎不變（沒輪到的呼叫每 2.5–5 秒才自己再確認一次）。`RedisStore.from_url` 最多開 `max_connections` 條連線（預設 100），超過的呼叫排隊等連線，最多等 `timeout_s`；等不到時，那次借用照池的規則繼續等（和池滿一樣），不會改開新 session，也不會把 Redis 當成斷線。另外保留 `max_connections` 的十分之一（至少 2 條）專給歸還用：歸還才會空出 session，不能排在借用後面（實測 Redis 變慢、只有 4 條連線時，成功借到的次數因此多了 1.8 倍）。自己建立 client 時，可以用 `RedisStore(client, name=..., returns_client=...)` 做同樣的事。實測 2,000 個呼叫搶 20 個 session：4.5 秒內全部借到，沒有冷啟動、沒有逾時（改之前要 33 秒，有 825 次冷啟動）。

不需要另外啟動背景工作：逾時租約的收回、已被 AWS 回收的 session 的清理，都由借出時順便處理。`StopRuntimeSession` 在池自己的背景執行緒裡執行，不會拖慢歸還（在 Lambda 裡的情況見「在 AWS Lambda 裡呼叫」）。

其他操作：

```python
# 池滿、有人在等時通知（最多每秒一次）
pool.on_saturated(lambda state: alert(state))

# 部署新版 runtime 後呼叫：現有的 session 不再借出，並等它們停掉（最多 30 秒）
pool.flush()

# 指標：reuse_rate、false_warm、saturation、rate_limited 等
pool.metrics()

# 現在各狀態有幾個 session（free、leased、stopping…）；store 連不上時是 None
pool.state()

# 程式結束前：等背景的 StopRuntimeSession 做完
pool.join(timeout=10)
```

### 保溫（選用）

流量穩定時不需要保溫：只靠借還，實測就是 0% 冷啟動。兩個請求的間隔超過 idle 逾時（預設 15 分鐘），或已知某個時段會有尖峰時，可以讓 `Keeper` 維持 `keep_warm.min_free` 個可借的 session。它每執行一次（一個 tick），就 ping 快要閒置逾時的 session，並開新的 session 補足數量。**這是唯一會增加費用的功能**；沒在跑 `Keeper` 的時候，什麼都不保溫。

什麼時候保溫，由執行 `Keeper` 的排程決定，套件本身不管時段。長時間執行的服務可以開一個背景執行緒：

```python
from agentcore_session_pool import Keeper

keeper = Keeper(pool)
keeper.start()  # 每 5 秒一個 tick
keeper.stop()   # 程式結束時：等手上的 tick 做完，把負責權交給別的 process（沒呼叫的話，結束時自動做）
```

多個 process 共用 Redis 時，每個 process 都可以啟動 `Keeper`。它們透過 Redis 輪流負責：同一時間只有一個在保溫，其他的 tick 什麼都不做（`tick()` 回傳 `False`）。負責的 process 停下來時會立刻交出；當掉時，負責權到期後（`Keeper(pool, lead_ttl_s=30)`），其他 process 在下一個 tick 接手，預設最多約 35 秒。每個 `Keeper` 有自己的身分，所以一個 process 建一個就好，不要每次 tick 都新建：新建的要等前一個的負責權到期才能接手。`keeper.leading` 是它最近一個 tick 有沒有負責；換手時寫一行 INFO log。`lead_ttl_s` 要比最慢的 ping 長：tick 裡每開一個新 session 前續約一次，卡在一個 ping 上太久的話，負責權會被別人接走，對方會再補一次，多開的 session 閒置到逾時才消失。

#### Serverless：用 Terraform 開關

[`examples/keep-warm/`](examples/keep-warm/) 是一個 Terraform 模組：EventBridge Scheduler 依排程呼叫 Lambda，Lambda 每次執行一個 tick（[`handler.py`](examples/keep-warm/handler.py)）。

```hcl
module "keep_warm" {
  source = "./examples/keep-warm"

  enabled             = true                            # false：什麼都不建立，也不花錢
  min_free            = 10                              # 1–20
  schedule_expression = "cron(* 8-17 ? * MON-FRI *)"    # 平日 8:00–17:59，每分鐘一個 tick
  schedule_timezone   = "Asia/Taipei"

  pool_config = yamldecode(file("config.yaml"))         # 和應用程式同一份設定
  pool_name   = "my-agent"                              # 和應用程式的 RedisStore 同名
  redis_url_secret_arn = aws_secretsmanager_secret.redis.arn
  subnet_ids           = var.private_subnet_ids         # 要連得到 Redis 與 AgentCore
  security_group_ids   = [aws_security_group.keep_warm.id]
  lambda_zip           = "keep-warm.zip"                # 打包方式見 handler.py 開頭
}
```

- **同一時間只有一個 tick。** Lambda 的 reserved concurrency 是 1。每個執行環境的 `Keeper` 用同一個名字（`Keeper(pool, name=...)`），共用負責權，所以 tick 被函式逾時中斷時，下一次呼叫不必等它到期（那個 tick 借來還沒還的 session，租約到期後照常被收回、停掉）。tick 失敗時保留同一個池：Redis 恢復後，池會補送斷線期間沒送到的歸還；只有 Redis 位址（例如輪換過的密碼）變了才重建。常駐服務裡也有 `Keeper` 在負責的話，Lambda 的 tick 什麼都不做，回傳的 `led` 是 0。排程用非同步方式呼叫 Lambda（AWS 文件）。上一個 tick 還沒跑完時，新的呼叫會被節流，Lambda 會在 60 秒內（event 的最長保留時間）再試：它會晚一點、緊接著上一個 tick 執行，超過 60 秒就丟掉。tick 失敗則不重跑，因為下一個 tick 一分鐘後就到。
- **reserved concurrency 需要帳號有餘裕。** Lambda 要求帳號至少留 100 個不保留的並行數。並行上限只有 10 的新帳號，要先申請提高上限才能部署。
- **`min_free` 最多 20。** tick 會一個接一個開新 session，每個約 2 秒（實測冷啟動），整個 tick 要在函式逾時 50 秒內做完。每次 AWS 呼叫最多等 3 秒連線、10 秒回應，重試一次，所以一個卡住的呼叫只會讓那個 session 失敗，不會拖垮整個 tick。
- **排程停止後，session 自然閒置到逾時、被 AWS 回收**，不需要另外收尾。
- **`lead_s` 預設 120 秒**，大於兩個 tick 的間隔（1 分鐘），才不會有 session 在兩個 tick 之間變得不能借。
- **停止 session 在 tick 裡同步完成。** handler 的池設定 `background_threads=0`，因為 Lambda 在 handler 回傳後就會凍結。
- `pool_config` 的 `capacity`、`max_new_sessions_per_s` 要和應用程式相同：這兩個數字透過 Redis 共用。
- **警報。** Lambda 的 `Errors` 代表 tick 失敗（例如 Redis 連不上；失敗時會重新讀取連線字串，輪換過密碼的話下一次就用新的連線）。tick 根本沒執行時 `Errors` 是 0，所以還要看：排程的 `TargetErrorCount`、`InvocationDroppedCount`（`AWS/Scheduler`），以及 Lambda 的 `AsyncEventsDropped`。
- **VPC。** 函式要連得到 Redis，並透過 NAT gateway 或 VPC endpoint 連到：`bedrock-agentcore`（ping、停止 session）、`bedrock-agentcore-control`（讀 runtime 的逾時設定；`pool_config` 自己寫了 `session.idle_timeout_s` 與 `max_lifetime_s` 就不需要）、用 secret 時的 `secretsmanager`。
- 驗證到哪裡：`terraform test`（`examples/keep-warm/tests/`，用模擬的 AWS provider，不建立任何東西）檢查開啟、關閉、VPC 加 Secrets Manager 三種用法，以及三種錯誤設定會被擋下；CI 也會跑。`handler.py` 打包成 zip 後，接本機的 Redis 實際執行過 tick（runtime 用替身），保溫的 session 會借給應用程式的池。**還沒有部署到 AWS 上執行過。**

### 選哪一種 store

| | 記憶體（預設） | Redis | DynamoDB | PostgreSQL |
| --- | --- | --- | --- | --- |
| 幾個 process 共用 | 一個 | 多個 | 多個 | 多個 |
| 要不要 VPC | 不用 | 要（ElastiCache 在 VPC 裡） | 不用 | 看資料庫在哪裡（RDS 在 VPC 裡） |
| 速率限制與 Keeper 負責權的時鐘 | 自己的 | Redis 的 | 各台機器的 | PostgreSQL 的 |
| 一次借還（本機量測） | 不經網路 | p50 0.43 毫秒、p99 0.54 毫秒 | DynamoDB Local：p50 4 毫秒、p99 12 毫秒 | p50 0.78 毫秒、p99 1.07 毫秒 |
| 一個池的吞吐量上限 | 單執行緒每秒 60 萬次以上（本機） | 沒量過上限；本機 8 個執行緒每秒約 6,000 次借還 | 每個池名稱每秒約 160 次借還（由 DynamoDB 的 partition 上限算出） | 沒量過上限；本機 8 個執行緒每秒約 3,300 次借還 |
| 沒有流量時的費用 | 無 | 節點常駐（金額沒查） | 按請求計費；有流量的 process 整理時的讀取約每月 US$0.45 | 用既有的資料庫，沒有另外的費用（多一點負載） |
| store 壞掉時 | 不會（在 process 裡） | 改開新 session（冷啟動），歸還記下來恢復後補送 | 同左 | 同左 |
| 實測到哪裡 | 全部測試 | Redis 7.4 單機與單節點叢集 | 只在 DynamoDB Local | 只在本機 PostgreSQL 17 |

「本機量測」是在同一台 Mac 上對 Docker 裡的伺服器量的（單執行緒 450 次、8 個執行緒各 450 次），只能拿來互相比較，不代表雲端上的延遲。

### 多個 process 共用一個池（Redis）

沒有指定 store 時，池只存在一個 process 裡。多台機器、多個 worker 或多個 Lambda 執行環境要共用同一批 session，就把 session 清單放進 Redis：

```python
import os

from agentcore_session_pool import RedisStore

runtime = BotoRuntime.from_config(cfg.runtime)
store = RedisStore.from_url(os.environ["POOL_REDIS_URL"], name="my-agent")
pool = SessionPool(cfg, runtime, store=store)
```

- **同一個 Redis 上 `name` 相同的 process 共用一個池。** `capacity` 與 `max_new_sessions_per_s` 變成所有 process 加起來的上限。一個 runtime endpoint 用一個 `name`。
- **不會重複借出。** 每個操作是一段 Lua script，Redis 會一次執行完，兩個 process 不會借到同一個 session。持有者當掉時，其他任何一個 process 都會在租約到期後收回並停掉那個 session。
- **Redis 連不上時服務照常。** 借出改為直接開新的 session（會冷啟動），不拋錯。Redis 有回應、只是連線都在用時不算連不上：借用照池的規則等待（自己寫 store 時，這種情況拋 `StoreBusy`）。`from_url` 建立的連線每次最多等 0.5 秒（`timeout_s`），失敗會立刻重送一次，所以第一個遇到的請求最多等 1 秒；之後的 1 秒內（`outage_pause_s`）其他請求不再嘗試、立刻改開新 session，時間到了也只讓一個請求去試。自己建立 client 再傳入 `RedisStore(client, name=...)` 時，逾時與重試要自己設：`redis.Redis(host=...)` 的預設會重試 10 次，實測連不上時要 3.8 秒才放棄。
- **斷線期間歸還的 session 不會丟。** 歸還送不到 Redis 時，池會記住，等 Redis 恢復後（下一次借出或下一次整理時）補送，session 照常重複使用。實測 Redis 卡住 1.1 秒、期間歸還 9 個 session：恢復後 9 個都回到池裡，沒有任何一個被停掉。
- **store 出錯會寫 log。** 池每 30 秒最多寫一行 WARNING（logger 名稱 `agentcore_session_pool`），帶著次數與最近一次的錯誤訊息；`pool.stats.store_errors` 是累計次數。連不上以外的錯誤也一樣處理（權限不足、連到唯讀的 replica、key 名稱被別的資料佔用）：服務不中斷，但每個請求都會冷啟動，要靠這行 log 或這個數字發現。Redis 太忙（連線都在用）另外寫一行，計入 `pool.stats.store_busy`，不算進 `store_errors`：借用這時是等待、不是冷啟動，依 `store_errors` 設的警報只在 store 真的出問題時才響。`pool.state()` 這時回傳 `None`，`pool.metrics()` 少了從 store 讀的五個值（free、draining、leased、stopping、saturation），兩者都不拋錯，也一樣計入 `store_errors`。
- **時鐘。** 新 session 的速率限制以 Redis 的時鐘計算，不受各台機器時鐘差異影響。租約到期用的是各台機器自己的時鐘，機器之間的時鐘差要遠小於 `lease_ttl_s`（有 NTP 即可）。
- **保溫。** 每個 process 都可以啟動 `Keeper`，同一時間只有一個在做事，負責權記在 Redis，用 Redis 的時鐘計時。serverless 用上面「保溫」的 Terraform 範例。
- **Redis 的設定。** 這些 key 沒有設定過期時間，`maxmemory-policy` 要用 `noeviction` 或 `volatile-*`；`allkeys-*` 可能只淘汰其中幾個 key，留下借不出去也清不掉的 session。
- **叢集。** 一個池的 key 都在同一個 hash slot。`from_url` 建立的是一般的 client，適用於單機、主從，以及只有一個分片的叢集；多個分片的叢集要自己建立 redis-py 的 `RedisCluster` 再傳入 `RedisStore(client, name=...)`（一般的 client 連到別的分片會收到 `MOVED`，這是 Redis 文件記載的行為）。
- **測試過的環境。** Redis 7.4：單機、叢集模式，以及透過 `RedisCluster` client 連到單一節點的叢集，都通過全部共用測試。多個分片的叢集、Amazon ElastiCache、MemoryDB 與 Valkey 還沒有實測；如果它不允許 script 讀取時間，建立 store 時加上 `server_time=False`，速率限制與 `Keeper` 的負責權改用各台機器的時鐘（時鐘每差 50 毫秒，同一瞬間會多放行 1 個新 session；負責權換手的時間則會提早或延後，差的就是兩台機器的時鐘差）。
- 連線字串有密碼時，從環境變數或 Secrets Manager 讀取，不要寫進程式或設定檔；正式環境用 `rediss://`（TLS）。

### 多個 process 共用一個池（DynamoDB）

不想為了池去維運 Redis（VPC、ElastiCache、連線字串與密碼），可以把 session 清單放進 DynamoDB 表：不用 VPC、按請求計費、沒有伺服器要管，Lambda 呼叫端不必放進 VPC 也能用。代價是每次借還比 Redis 慢（一次 HTTPS 請求，Redis 是一段 Lua script），而且每個池有吞吐量上限（見下面「吞吐量」）。

```bash
pip install "agentcore-session-pool[aws,dynamodb]"   # boto3 1.45 以上
```

```python
from agentcore_session_pool import DynamoDBStore

runtime = BotoRuntime.from_config(cfg.runtime)
store = DynamoDBStore.from_table("agentcore-session-pool", name="my-agent", region="ap-northeast-1")
pool = SessionPool(cfg, runtime, store=store)
```

表要先建好。測試或試用可以在部署時呼叫一次 `store.create_tables()`（按請求計費，建好才返回；表已經存在時什麼都不做；需要 `dynamodb:CreateTable` 權限，只借還的 process 不該有）；正式環境用 Terraform：

```hcl
resource "aws_dynamodb_table" "session_pool" {
  name         = "agentcore-session-pool"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "pool"
  range_key    = "sk"

  attribute {
    name = "pool"
    type = "S"
  }
  attribute {
    name = "sk"
    type = "S"
  }
  attribute {
    name = "state_at"
    type = "S"
  }

  # 借出時要「強一致」地找出最近歸還的 session，所以是 LSI，不是 GSI（GSI 不支援強一致讀取）
  local_secondary_index {
    name            = "by_state"
    range_key       = "state_at"
    projection_type = "ALL"
  }
}
```

- **同一張表上 `name` 相同的 process 共用一個池**，和 Redis 一樣：`capacity` 與 `max_new_sessions_per_s` 是所有 process 加起來的上限，一個 runtime endpoint 用一個 `name`。一張表可以放很多個池。
- **不會重複借出。** 每次改變 session 的狀態都是一個條件式寫入：只有 session 還是讀到時的樣子才會成功，兩個 process 不會借到同一個。會改變 session 數的操作（新增、確認停掉、閒置逾時後忘掉）是 transaction，連同計數一起寫，名額不會超過 `capacity`。決定事情的讀取都是強一致讀取。實測：4 個 process 搶 3 個 session、各借還 100 次，沒有任何一次同時持有。
- **IAM。** 呼叫端與 Keeper 需要 `dynamodb:GetItem`、`dynamodb:Query`、`dynamodb:UpdateItem`、`dynamodb:PutItem`、`dynamodb:DeleteItem`，資源是表本身與 `table/<表名>/index/*`。transaction 沒有自己的 IAM action，裡面的每個動作照 `PutItem`、`UpdateItem`、`DeleteItem` 檢查（[DynamoDB 文件](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/transaction-apis-iam.html)）。
- **時鐘。** DynamoDB 的條件式讀不到伺服器時間，所以速率限制、租約與 Keeper 的負責權都用各台機器自己的時鐘（Redis 版的速率限制與負責權用 Redis 的時鐘）。機器之間的時鐘差 d 秒，同一瞬間會多放行 d × `max_new_sessions_per_s` 個新 session（每秒 20 個時，差 50 毫秒多 1 個），負責權換手也會提早或延後 d 秒。在 AWS 上用 Amazon Time Sync Service，時鐘差通常在 1 毫秒左右。**每台機器都要校時**：時鐘快了 d 秒的機器會把排程寫到 d 秒之後，其他機器在這 d 秒內開不了新 session（最多 60 秒；排程比自己的時鐘超前 60 秒以上時，視為那台機器的時鐘有問題，從現在重新排）。Redis 版用 Redis 的時鐘，沒有這個問題。
- **吞吐量。** 一個池的所有資料都在同一個 partition key 底下（LSI 的強一致讀取需要這樣），而一個 partition key 每秒最多 1,000 個寫入單位、3,000 個讀取單位；有 LSI 的表也不會為了流量把它拆開（[DynamoDB 文件](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/bp-partition-key-design.html)、[AWS Database Blog](https://aws.amazon.com/blogs/database/part-3-scaling-dynamodb-how-partitions-hot-keys-and-split-for-heat-impact-performance/)）。在 DynamoDB Local 用 `ReturnConsumedCapacity` 量到的用量：借出 = 1 次查詢（1 讀取單位）+ 1 次更新（3 寫入單位：表 1 個，LSI 的排序鍵改變要刪一筆、加一筆共 2 個）；歸還 = 3 寫入單位。所以一次借還是 6 寫入單位，每個池名稱每秒最多約 1,000 ÷ 6 ≈ 160 次借還（`renew` 每次再加 3）。新開一個 session 另外要 1 次排程（1 讀取 + 1 寫入）與 1 次 transaction（6 寫入）；停掉一個 session 是 9 寫入：先改成「停止中」（3 寫入，和歸還一樣是排序鍵改變），確認停掉時再 1 次 transaction（6 寫入）。這些受每秒 25 個新 session 的上限約束，佔得不多。超過每秒約 160 次借還的流量用 Redis，或把流量分給多個 `name`（各自的 `capacity` 加起來仍要低於帳號名額）。
- **費用。** 以 US East (N. Virginia) 的按請求計費（每百萬寫入單位 US$0.625、每百萬讀取單位 US$0.125，[DynamoDB 定價頁](https://aws.amazon.com/dynamodb/pricing/) 2026-12-17 查閱）計算，一次借還 6 寫入 + 1 讀取 ≈ US$0.0000039，一百萬個請求約 US$3.9。另外每個 process 在有借出時每 5 秒最多整理一次，每次至少 7 次查詢（每次查詢最少算 1 個讀取單位），一直有流量的 process 一個月約 360 萬讀取單位、約 US$0.45；等待 session 的請求輪詢時，每次也是 1 個讀取單位。東京區域的單價沒有查證。
- **DynamoDB 連不上時服務照常**，和 Redis 一樣：借出改為直接開新的 session（會冷啟動），歸還記下來等恢復後補送。`from_table` 建立的 client 連線與每次回應最多等 0.5 秒（`timeout_s`），失敗會再送一次（botocore 1.45 起最多再等 25 毫秒，所以 `[dynamodb]` 要求 boto3 1.45 以上），之後的 1 秒內（`outage_pause_s`）其他請求不再嘗試，時間到了只讓一個請求去試。連不上（連線錯誤、逾時、5xx）才會暫停；DynamoDB 有回應的錯誤（`AccessDeniedException`、表不存在、`ValidationException`）不暫停，一樣改開新 session、寫 WARNING、計入 `store_errors`。被限流（`ProvisionedThroughputExceededException`、`ThrottlingException`、`RequestLimitExceeded`、transaction 一直互相衝突）算 store 太忙（`StoreBusy`），借用照池的規則等待，計入 `store_busy`。
- **transaction 衝突。** 計數項目每次新增、確認停掉、閒置逾時忘掉 session 時都會寫到。真的 DynamoDB 遇到同時寫同一個項目的 transaction 會直接取消其中一個（`TransactionConflict`），不會排隊（DynamoDB Local 會排隊，所以本機測不出來）。被取消時隨機退避後重試，最多 8 次、總共最多約 0.25 秒，還是衝突才算 `StoreBusy`；整理時某一個 session 一直衝突，就留給下一次整理，其他的照做。**真的 DynamoDB 上衝突有多常發生還沒有量過。**自己建立 client 再傳入 `DynamoDBStore(client, table, name=...)` 時，逾時與重試要自己設：boto3 的預設是連線與讀取各等 60 秒。
- **連線數。** `from_table` 的 `max_connections`（預設 100）是保留重複使用的 HTTP 連線數。botocore 不會讓呼叫排隊等連線，超過時另開一條、用完關掉，所以不需要 Redis 版那種給歸還專用的連線。
- **重送。** botocore 沒收到回應會重送。新增 session 的 transaction 帶 `ClientRequestToken`，重送拿回原本那張租約；確認停掉、閒置逾時忘掉的重送，第二次會因為項目已經不在而不再扣計數；借出的重送會多借一個 session，它在租約到期後被收回、停掉（和 Redis 版相同的取捨）。
- **`pool.state()` 不是一個瞬間的快照。** 它是一次分頁查詢，讀的同時有 session 在改變狀態時，各狀態的數字可能差一兩個。只用在指標與觀察，借出與名額的判斷不依賴它。
- **prefork。** `from_table` 建立的 store 在 fork 出來的子 process 第一次呼叫時會自己建立新的 client；自己傳入 client 的話，要在 fork 之後再建立 store。
- **測試過的環境。** 只在 DynamoDB Local 3.3 上跑過全部共用測試、與記憶體版的隨機比對，以及多 process 的測試（不重複借出、共用一個速率、Keeper 只有一個在做事、當掉的 process 的租約被收回）。在 DynamoDB Local 上，一次借還（借出加歸還）p50 4.0 毫秒、p99 12 毫秒（本機、500 次）；**真的 DynamoDB 還沒有測過**：延遲、transaction 衝突的頻率（見上）、實際的限流行為與帳單上的用量都還沒有實測。

### 多個 process 共用一個池（PostgreSQL）

已經在用 PostgreSQL（例如 RDS、Aurora），不想為了池再多維運 Redis 或 DynamoDB，可以把 session 清單放進 PostgreSQL。

```bash
pip install "agentcore-session-pool[aws,postgres]" "psycopg[binary]"
```

`[postgres]` 只裝 `psycopg` 與 `psycopg-pool`，不指定 libpq 從哪裡來：這是 psycopg 文件對函式庫的建議，由應用程式決定。Lambda 與一般容器用 `psycopg[binary]`（自帶 libpq）；系統已經有 libpq 的話可以只裝 `psycopg`，或用 `psycopg[c]`。

```python
import os

from agentcore_session_pool import PostgresStore

runtime = BotoRuntime.from_config(cfg.runtime)
store = PostgresStore.from_url(os.environ["POOL_DATABASE_URL"], name="my-agent")
pool = SessionPool(cfg, runtime, store=store)
```

**表要先建好。** store 只讀寫資料列，不會在借還的路上執行 DDL。可以呼叫一次 `store.create_tables()`（可以重複執行，多個 process 同時執行也沒問題；需要在資料庫上 `CREATE` 的權限），或把下面的 DDL 放進自己的 migration。預設的 schema 是 `agentcore_session_pool`，`PostgresStore.from_url(..., schema="...")` 可以換：

```sql
CREATE SCHEMA IF NOT EXISTS agentcore_session_pool;

CREATE TABLE IF NOT EXISTS agentcore_session_pool.sessions (
    pool        text             NOT NULL,
    session     text             NOT NULL,
    state       text             NOT NULL CHECK (state IN ('F', 'A', 'L', 'S')),
    created     double precision NOT NULL,
    used        double precision NOT NULL,
    token       bigint           NOT NULL,
    owner       text,
    lease_ends  double precision,
    stop_tried  double precision,
    doomed      boolean          NOT NULL DEFAULT false,
    PRIMARY KEY (pool, session)
);
-- Borrowing (the latest free first), draining (the oldest), idling out
CREATE INDEX IF NOT EXISTS sessions_by_use ON agentcore_session_pool.sessions (pool, state, used);
-- Leases running out
CREATE INDEX IF NOT EXISTS sessions_leased ON agentcore_session_pool.sessions (pool, lease_ends)
    WHERE state = 'L';

CREATE TABLE IF NOT EXISTS agentcore_session_pool.pools (
    pool       text             PRIMARY KEY,
    held       integer          NOT NULL DEFAULT 0,
    next_slot  double precision,
    last_slot  double precision,
    seq        bigint,
    grant_mark bigint,
    leader     text,
    lead_ends  double precision
);

CREATE TABLE IF NOT EXISTS agentcore_session_pool.schema_version (
    version     integer     PRIMARY KEY,
    applied_at  timestamptz NOT NULL DEFAULT now()
);
INSERT INTO agentcore_session_pool.schema_version (version) VALUES (1) ON CONFLICT DO NOTHING;
```

`schema_version` 記錄表的版本（目前是 1），之後表的結構有改變時靠它升級；`store.schema_version()` 會回傳目前的版本，沒有表時回傳 `None`，部署時可以用來檢查。

- **同一個資料庫、同一個 schema 上 `name` 相同的 process 共用一個池**，和 Redis、DynamoDB 一樣：`capacity` 與 `max_new_sessions_per_s` 是所有 process 加起來的上限，一個 runtime endpoint 用一個 `name`。一組表可以放很多個池。
- **不會重複借出。** 每個操作是一個 SQL 指令、一個 transaction、一次來回（READ COMMITTED）。借出時用 `FOR UPDATE SKIP LOCKED` 鎖住要借的那一個 session：同時借用的人不會互相等待，也不會借到同一個。名額記在池的那一列（`held`），新增 session 時以條件更新加一，PostgreSQL 會在等到這一列的鎖之後，用最新的值重新檢查條件，所以多個 process 加起來不會超過 `capacity`；確認停掉、閒置逾時忘掉 session 時在同一個指令裡減一。實測：4 個 process 搶 3 個 session、各借還 300 次，沒有任何一次同時持有；6 個 process 一起反覆新增、停掉，`capacity` 3 從沒超過；8 個與 32 個執行緒同時借同樣數量的閒置 session，每個都借到、沒有重複。
- **權限。** 執行時只需要：schema 的 `USAGE`；`sessions` 與 `pools` 的 `SELECT`、`INSERT`、`UPDATE`、`DELETE`；`schema_version` 的 `SELECT`（已用只有這些權限的角色實測）。`create_tables()` 另外需要建立 schema 與表的權限，可以交給管理資料庫的人先執行上面的 DDL。
- **連線。** `from_url` 開兩個 psycopg 連線池：借用用的最多 `max_connections` 條（預設 20），歸還（`release`、`stopped`）另外最多 `max(2, max_connections // 10)` 條，和 Redis 版一樣，負載高時歸還不會排在借用後面。連線都在用時，呼叫最多等 `timeout_s`（預設 0.5 秒）；等不到算 store 太忙（`StoreBusy`），借用照池的規則等待，不開新 session。連線池從 1 條開始、一次多開一條，同時湧入的請求等它長大時也算太忙；只有連線嘗試失敗、或池裡一條連線都沒有時才算連不上（實測 300 個請求同時湧入、每次連線 50 毫秒：300 個都借到，沒有一次算成連不上；修正前有 24 次）。每個 process 最多開 `max_connections` 加上歸還用的連線，乘上 process 數要低於資料庫的 `max_connections`（用 RDS Proxy 時是 proxy 的上限）。
- **時鐘。** 速率限制與 `Keeper` 的負責權用 PostgreSQL 的時鐘（`clock_timestamp()`），不受各台機器時鐘差異影響；租約到期用各台機器自己的時鐘，機器之間的時鐘差要遠小於 `lease_ttl_s`。資料庫不允許的話，`server_time=False` 改用各台機器的時鐘。時間存成 `double precision`，和 Python 的 float 完全相同，不會因為四捨五入提早或延後。
- **PostgreSQL 連不上時服務照常**，和 Redis 一樣：借出改為直接開新的 session（會冷啟動），歸還記下來等恢復後補送。連不上（連線錯誤、伺服器關閉或重新啟動、`statement_timeout` 逾時、資源不足）時，之後的 1 秒內（`outage_pause_s`）其他請求不再嘗試，時間到了只讓一個請求去試。連線在執行中斷掉時（伺服器重新啟動、閒置的連線被 NAT 遺忘），換一條新的連線重送一次；伺服器關閉或重新啟動（`AdminShutdown` 等）時，同時換掉池裡其他的連線，只是一條連線斷掉則不動其他連線。PostgreSQL 有回應的錯誤（權限不足、表不存在、唯讀的 replica）不暫停，一樣改開新 session、寫 WARNING、計入 `store_errors`。等鎖逾時、deadlock、serialization failure 會隨機退避後重試，最多 4 次、總共最多約 28 毫秒，還是不行才算 `StoreBusy`。實測（本機）：PostgreSQL 重新啟動（`docker restart`，約 0.3 秒）時，約 1.5 秒內的借出是新開的 session（5 次都是），之後恢復重複使用，期間歸還的 session 都回到池裡。
- **資料庫卡住時，每個呼叫最多約 `timeout_s` 的兩倍（再加 0.2 秒）。** `statement_timeout` 是伺服器自己計時的：伺服器整個凍結（VM 暫停、儲存卡住），或中間的 RDS Proxy 在 failover 時把查詢留著等（最多 `ConnectionBorrowTimeout`，預設 2 分鐘；它會不會轉送取消請求，文件沒有寫），它都管不到；TCP 也還有回應，`tcp_user_timeout` 不會觸發。所以 store 自己計時：等連線最多 `timeout_s`（等不到算太忙），拿到連線之後，指令另外有 `timeout_s` 加 0.2 秒；到時還沒有回應，就由一個監看執行緒關閉那條連線的 socket（`shutdown` 一個在指令開始時複製的檔案描述子，原本的留給 psycopg 自己關），呼叫立刻失敗、算連不上，那條連線關掉、由連線池換掉。只有用完自己整段時間的指令才算連不上，等連線花掉的時間不算（實測 4 條連線、12 個執行緒、每個指令 0.1–0.4 秒：沒有一次算成連不上、沒有借出後被丟下的租約；修正前 28 次）。這種呼叫不重送：可能已經執行過。連線斷掉後的重送也要呼叫還有時間才做，所以重送最多再多一段指令的時間。實測（本機，`docker pause`，30 個執行緒借還）：最慢的呼叫 0.73 秒（修正前 8.07 秒）。複製檔案描述子每次約 0.5 微秒（一次借還約 0.5 毫秒）。自己傳入連線池時，`timeout_s` 沒給就用連線池的 `timeout`（psycopg_pool 預設 30 秒），建議明確給。
- **網路不通、沒有回應時。** `statement_timeout` 是伺服器端的設定，封包整個不見時管不到。`from_url` 在連線上設了 `tcp_user_timeout`（`timeout_s` 的兩倍，至少 1 秒）與 TCP keepalive：在 Linux 上（包括 Lambda），送出的資料這麼久沒有收到確認，連線就算斷掉。macOS 不支援 `tcp_user_timeout`，這種情況要等 TCP 自己放棄。**這種情況沒有實測過。**
- **重送。** psycopg 自己不會重送。store 只在連線斷掉時重送一次，指令可能已經執行過，所以每個指令重送都不會做第二次，而是找出第一次做了什麼、照樣回答：
  - 借出（`acquire`）、新增（`register`）、保溫的借出（`lease_due`）：比對 Python 產生的租約 token，拿回第一次借到的那個 session，不會多借。
  - 歸還、收回逾時租約、flush、取出要停的 session（`pop_draining`）、到期要重試停止的（`stops_due`）：第一次改過的列會留下這次呼叫的隨機標記（存在 `token` 欄，那一列不是借出中時沒有其他用途），重送找到標記就回答同樣的結果（例如歸還回答 `freed`／`retired`，不會變成 `stale`）。
  - 速率限制的名額（`take_grant`、`book_grant`）：池的那一列記下最後一次發名額的標記（`grant_mark`），重送拿回同一個名額，不會多用一個。
  - 續約、確認停掉、`return_grant`、`mark_recreated`、`lead`／`resign`、`state` 本身執行兩次結果相同。
  - 例外：閒置逾時被刪掉的 session 重送後不會再列出來（列已經不在），池只少記 `idle_expired`／`stops_abandoned` 的次數，沒有其他影響。兩次之間別的 process 先拿了名額時，名額重送會再拿一個（第一個浪費掉，少開一個新 session）。第一次的指令在伺服器上還沒做完時（連線斷了、後端還在跑），重送看不到它，可能多借一個：它在租約到期後被收回、停掉。
  - 這些都有測試：每個指令執行後讓回應遺失，看重送的回答與資料。
- **RDS Proxy 與 PgBouncer。** 從 Lambda 連 RDS 時用 RDS Proxy。store 不用 `SET` 改連線狀態（RDS Proxy 遇到 `SET` 會把連線釘住，[RDS Proxy 文件](https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/rds-proxy-pinning.html)），也不用 sequence、advisory lock、暫存表。逾時設定平常放在連線建立時的 `options` 參數裡，但 [RDS Proxy 的文件](https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/rds-proxy-connecting.html) 列出的 PostgreSQL 啟動參數是 `user`、`database`、`application_name`、`client_encoding`、`DateStyle`、`TimeZone`、`extra_float_digits`、`search_path`，`options` 不在其中（送了會怎樣，文件沒有寫）。所以 `from_url(..., server_timeouts=None)`（預設）遇到 RDS Proxy 的端點（`*.proxy-*.rds.amazonaws.com`）就不送 `options`；用自訂網域名稱連 proxy 時要自己給 `server_timeouts=False`。這時伺服器端的逾時改設在資料庫角色上：

  ```sql
  ALTER ROLE pool_app SET statement_timeout = '500ms';   -- timeout_s
  ALTER ROLE pool_app SET lock_timeout = '100ms';        -- timeout_s 的五分之一
  ALTER ROLE pool_app SET idle_in_transaction_session_timeout = '5s';
  ```

  RDS Proxy 的初始化查詢（`InitQuery`）不要用來設定：AWS CDK 的文件寫著它目前不支援 PostgreSQL。就算伺服器端沒有逾時，store 自己的期限（上一段）還是會讓每個呼叫在約 `timeout_s` 的兩倍內結束。另外，**`ConnectionBorrowTimeout` 要設短**（例如 1 秒）：它是 proxy 等可用連線的時間，failover 時查詢會被留著等這麼久，預設 2 分鐘；設短讓呼叫很快拿到錯誤（store 的期限一樣會切斷，但連線會被換掉）。預設不在伺服器上 prepare 指令（`prepared=False`）：本機量到 prepare 與否借還延遲相同（p50 0.78 與 0.86 毫秒），沒有理由冒釘住連線的風險。store 的每個指令都是獨立的 transaction，所以 PgBouncer 可以用 transaction 模式；PgBouncer 預設只接受它認得的啟動參數（見 PgBouncer 文件的 `ignore_startup_parameters`），`options` 可能被拒絕，這時也用 `server_timeouts=False` 加上 `ALTER ROLE`。**都還沒有實測的部分**：RDS Proxy 與 PgBouncer 實際連線、RDS Proxy 是否釘住 store 的連線、failover 時的行為、`ConnectionBorrowTimeout` 設短後的效果。
- **自己傳入連線池時**，連線要是 autocommit 模式，並設定 `statement_timeout` 與 `lock_timeout`；那個池只給 store 用：store 靠「自己借出幾條連線」分辨連線都在用（忙）與連不上。
- **吞吐量。** 一次借還是兩個指令（借出一個、歸還一個），各更新一列 session。名額與排程那一列只在新增 session、取得新 session 的名額、確認停掉、閒置逾時與 Keeper 換手時才寫，受每秒 25 個新 session 的上限約束。本機量到 8 個執行緒每秒約 3,300 次借還；真正的上限取決於資料庫的規格，**沒有量過**。
- **prefork。** `from_url` 建立的 store 在 fork 出來的子 process 第一次呼叫時會自己建立新的連線池，父 process 的連線留給父 process（psycopg 不會在子 process 裡關掉它們）；自己傳入連線池的話，連線池和 store 都要在 fork 之後才建立：在 fork 之前建立的話，子 process 的第一次呼叫就會拋 `RuntimeError`，不會默默用到父 process 的連線。子 process 呼叫 `store.close()` 不會關掉父 process 的連線池。
- **測試過的環境。** 只在本機的 PostgreSQL 17.12 上跑過全部共用測試、與記憶體版的隨機比對、多 process 的測試（不重複借出、不超過 `capacity`、共用一個速率、Keeper 只有一個在做事、當掉的 process 的租約被收回），以及 6 個 process 隨機 `kill -9` 84 次的混亂測試（結束後名額的計數與實際的 session 數一致，沒有重複借出，同時存在的 session 從沒超過 `capacity`）、32 個執行緒做所有操作 60 秒期間 `pg_terminate_backend` 8,140 次（沒有重複借出，名額計數一直與實際一致）。**RDS、Aurora、RDS Proxy、PgBouncer 都還沒有測過**，雲端上的延遲也沒有量過。
- 連線字串有密碼時，從環境變數或 Secrets Manager 讀取，不要寫進程式或設定檔；正式環境加上 `sslmode=require`（或 `verify-full`）。

### 在 AWS Lambda 裡呼叫

呼叫端本身是 Lambda 時，池建在 handler 外面，同一個執行環境之後的呼叫都沿用它（連同 Redis 的連線），並且用 `RedisStore`：

```python
import json
import os

import boto3
from agentcore_session_pool import BotoRuntime, RedisStore, SessionPool, load_config

cfg = load_config("config.yaml")  # 和 handler 一起打包
pool = SessionPool(
    cfg,
    BotoRuntime.from_config(cfg.runtime),
    store=RedisStore.from_url(os.environ["POOL_REDIS_URL"], name="my-agent"),
)
client = boto3.client("bedrock-agentcore", region_name=cfg.runtime.region)


def handler(event, context):
    with pool.session() as s:
        resp = client.invoke_agent_runtime(
            agentRuntimeArn=cfg.runtime.arn,
            qualifier=cfg.runtime.qualifier,
            runtimeSessionId=s.id,
            payload=json.dumps(event).encode(),
        )
        return json.loads(resp["response"].read())
```

- **要用 `RedisStore`、`DynamoDBStore` 或 `PostgresStore`（經由 RDS Proxy）。** 一般的 Lambda 一個執行環境一次只處理一個請求。用記憶體 store 的話，每個執行環境各有一個池：只有同一個執行環境的下一次呼叫能重複使用 session；`capacity` 與 `max_new_sessions_per_s` 也是每個執行環境各算各的，擋不住帳號每秒 25 個新 session 的上限；執行環境被 Lambda 回收時，它手上的 session 沒有人停，會一直佔著名額到閒置逾時。
- **背景執行緒會跟著凍結。** handler 回傳後 Lambda 就凍結執行環境，背景裡還沒做完的 `StopRuntimeSession` 要等下一次呼叫才繼續；執行環境被回收的話就不會做。
  - 池裡的 session 不受影響：要停的 session 在 Redis 裡記為「停止中」，30 秒後任何一個執行環境都會再試。實測讓一個 process 在歸還後、停止前被砍掉，另一個 process 在 30 秒後把它停掉了。
  - 不在池裡的 session（Redis 連不上時臨時開的，或 `on_exhausted: overflow` 開的）沒有記錄。它的停止沒做的話，會佔一個名額到閒置逾時（預設 15 分鐘）。
  - 不建議設 `background_threads=0`：那樣停止會在請求裡同步執行，回應要多等一次 `StopRuntimeSession`。
- **`lease_ttl_s` 不要小於函式的逾時。** 函式逾時時 Lambda 直接中止執行，`with` 區塊結束時的歸還不一定會跑。這時那個 session 會在租約到期後被收回並停掉，這是對的，因為原請求可能還在 AgentCore 上執行。反過來，租約比函式逾時短的話，還在正常執行的長請求會被收回；串流或長請求要用 `renew()` 續約。
- **`acquire_timeout_s` 要遠小於函式的逾時。** 等待 session 的時間也算在 Lambda 的執行時間與費用裡。
- **凍結後的 Redis 連線。** 實測兩種情況。連線被 Redis 那端關掉：下一次呼叫自動重連，多花約 2 毫秒。連線被中間的 NAT 或防火牆遺忘、沒有回應：第一次呼叫等 0.5 秒（`timeout_s`）後重送成功。兩種情況都照常借到原本的 session，沒有記成 store 錯誤。
- **網路。** 函式要放在連得到 Redis 的 VPC 子網路裡，並且透過 NAT gateway 或 VPC endpoint 連到 `bedrock-agentcore`（呼叫 agent、停止 session）與 `bedrock-agentcore-control`（建立池時讀 runtime 的逾時設定；設定檔寫了 `session.idle_timeout_s` 與 `max_lifetime_s` 就不需要）。
- **保溫可以是另一個 Lambda。** 用 `examples/keep-warm` 的排程執行，指向同一個 Redis、同一個 `name`。
- **指標。** 每次呼叫結束前呼叫 `EmfReporter.emit()`（見「指標輸出」）。
- 沒有測過 Lambda SnapStart。

### 指標輸出（選用）

`pool.metrics()` 的數字可以送到 CloudWatch 或 OpenTelemetry。兩者都要自己啟動，不在借還的路徑上，設定好之後也不會把錯誤丟回你的程式（失敗會寫 log，數字下次再送）。

```python
from agentcore_session_pool.telemetry import EmfReporter, instrument_opentelemetry

# CloudWatch：embedded metric format，一行一筆，預設寫到 stdout。
# 這一行進了 CloudWatch Logs（Lambda、送 log 到 CloudWatch 的容器）就會變成指標
# 一個池只建一個 reporter，跟池放在一起（Lambda 就放在 handler 外面）：
# 它記得上一行送到哪裡，每次新建都會從頭算，重複送出
reporter = EmfReporter(pool)
reporter.start()  # 每 60 秒一行；程式結束時會自動補寫最後一行
reporter.stop()  # 或自己停：寫最後一行、等執行緒結束
reporter.emit()  # 或自己決定何時寫，例如 Lambda 每次呼叫結束時（不必 start）

# OpenTelemetry：pip install "agentcore-session-pool[otel]"
# 多久收一次、送去哪裡，由你設定的 OpenTelemetry SDK 決定
instrument_opentelemetry(pool)
```

| 數字 | CloudWatch（EMF） | OpenTelemetry |
| --- | --- | --- |
| 次數：`reused`、`created`、`false_warm`、`saturated`、`rate_limited`、`exhausted`、`overflow`、`stop_errors`、`store_errors`、`store_busy`、`ping_errors` 等 22 個 | 上一行之後的增加量，名稱改成 `Reused`、`FalseWarm` 這種寫法 | 累計值，`agentcore.session_pool.reused` 這種寫法 |
| 等待時間 `wait_s_total` | `WaitTime`（秒） | `agentcore.session_pool.wait_time`（秒） |
| session 數 | `Free`、`Draining`、`Leased`、`Stopping` | `agentcore.session_pool.session.count`，以 `agentcore.session_pool.session.state` 屬性區分 |
| 上限、等待中的呼叫 | `Capacity`、`Waiting` | `agentcore.session_pool.session.max`、`agentcore.session_pool.session.pending_requests` |
| 使用率 | `Saturation`（0 到 1） | 無，用 leased 除以 max |

- 不輸出比例（`reuse_rate`、`false_warm_rate`）：請在圖表上用次數相除，比例的平均不等於整體的比例。`wait_s_max` 是開機以來的最大值，也不輸出。
- CloudWatch 的命名空間預設是 `AgentCoreSessionPool`，唯一的維度是 runtime 的 ID（不含帳號 ID）。可以用 `namespace`、`dimensions` 改。每一組不同的維度值會多出 30 個自訂指標，各自計費，不要放請求或 session 的 ID。CloudWatch 會默默丟掉的名稱或值（命名空間用了英數字與 `. - _ / # :`、空白以外的字元、太長、超過 30 個維度），這裡建立時就會拒絕。
- OpenTelemetry 的名稱比照它的資料庫連線池指標（`db.client.connection.*`）。一個 meter 上可以有多個池，用 `attributes` 區分，例如 `attributes={"pool": "chat"}`；新的池沿用已經不在的池的 `attributes`（例如重新設定後重建），次數會接著累加，不會掉回 0。
- 多個 process：次數是各 process 自己的，加總即可。session 數在記憶體 store 也是各 process 自己的；共用的 store（Redis）則是每個 process 回報同一個池，要取最大值，不是加總。
- store 連不上時，次數照常輸出，只少了 session 數（和 `Saturation`）。每次收集會讀一次 store；共用 store 是一次網路往返。
- prefork 伺服器（例如 gunicorn `--preload`）：`EmfReporter(...).start()` 與 `instrument_opentelemetry()` 都要在 fork 之後、每個 worker 各做一次，和 `Keeper` 一樣。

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
| `keep_warm.min_free` | 0 | 保溫：`Keeper` 執行時，至少維持幾個可借的 session。**這是唯一會增加費用的功能**，預設關閉 |
| `keep_warm.lead_s` | 60 | 閒置的 session 離不能借還有這麼久時就 ping 它；要大於兩個 tick 的間隔（每分鐘一個 tick 時設 120） |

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
| Store 太忙（`StoreBusy`，例如連線都在用） | 和池滿一樣等待；store 沒有壞，池的上限照樣有效 |

縮容不需要另外的演算法：LIFO 讓流量集中在少數幾個 session 上，多出來的 session 會自然閒置到逾時，由 AWS 回收。

## 目前的限制

這是 0.1 版（Alpha），請先在非正式環境評估。

- **共用的 store 有 Redis、DynamoDB 與 PostgreSQL。** 沒有指定 store 時用的是記憶體 store：每個 process 有自己的池，`capacity` 和 `max_new_sessions_per_s` 都是每個 process 各自計算，所有 instance 加起來的 session 數要低於帳號名額、每秒新 session 數要低於 25。在 AWS Lambda 上，每個執行環境一次只處理一個請求，各自的池最多只有 1 個 session，要用共用的 store 才能跨執行環境重複使用。DynamoDB store 只在 DynamoDB Local 上測過，PostgreSQL store 只在本機的 PostgreSQL 17 上測過；要用其他儲存，可以自行實作 `SessionStore` Protocol。
- **每秒上限只計算池自己新開的 session。** 借出的 session 如果其實已經被回收（假熱），AWS 會重新啟動 microVM，這不在計算內。
- **prefork 伺服器**（例如 gunicorn `--preload`）：fork 出來的子 process 會從空的池開始，fork 之前的 session 留給父 process 使用。`Keeper` 要在 fork 之後才啟動。
- **「實測結果」的數字不是用 `BotoRuntime` 量的**，而是另一份介面相同的實作。`BotoRuntime` 本身的每個操作已經對真實的 runtime 驗證過（2026-12-15，ap-northeast-1，Runtime V2）：讀取逾時設定、ping（新 session 回報冷啟動，同一個 session 第二次不是）、停止（停止後再 ping 是新的 microVM）、池的借還與 `flush`、Keeper 預先開 session。對已經不在的 session 呼叫停止，AWS 回 404，視為已停止；runtime 或 endpoint 名稱打錯時也是 404，但訊息不同，會當成錯誤，由池記錄原因並重試。
- **還沒驗證**：同一個 session 能不能先後被不同的使用者身分（JWT、`runtimeUserId`）呼叫。對啟用使用者層級授權的 runtime，這決定了能不能使用。
- async API 是用執行緒包起來的，不是原生 async：每個在等 session 的呼叫佔一個執行緒，Redis 的呼叫也在執行緒上做。

## 開發

```bash
uv pip install -e . --group dev   # 開發用的套件是 PEP 735 dependency group；pip 25.1 起也可以 pip install -e . --group dev
pytest --cov

# RedisStore 的測試需要一個真的 Redis；沒設 TEST_REDIS_URL 時會略過
docker run -d -p 127.0.0.1:6379:6379 redis:7-alpine
TEST_REDIS_URL=redis://127.0.0.1:6379/0 pytest --cov
# 再設 TEST_REDIS_CLUSTER_URL（叢集任一節點的位址），會用 RedisCluster client 把共用測試再跑一次
# DynamoDBStore 的測試用 DynamoDB Local；沒設 TEST_DYNAMODB_URL 時會略過（測試用假的憑證，不會連到 AWS）
docker run -d -p 127.0.0.1:8000:8000 amazon/dynamodb-local -jar DynamoDBLocal.jar -inMemory -sharedDb
TEST_DYNAMODB_URL=http://127.0.0.1:8000 pytest --cov
# PostgresStore 的測試需要一個真的 PostgreSQL；沒設 TEST_POSTGRES_URL 時會略過
# 測試只用自己建立的 schema（pool_test_<亂數>），結束時刪掉，不碰資料庫裡的其他東西
docker run -d -p 127.0.0.1:5432:5432 -e POSTGRES_PASSWORD=test -e POSTGRES_DB=pool postgres:17-alpine
TEST_POSTGRES_URL=postgresql://postgres:test@127.0.0.1:5432/pool pytest --cov
ruff check . && ruff format --check .
mypy
```
