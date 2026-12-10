# 羊毛雷达站 🐑📡

一个常驻运行的小扫描器 + Telegram 机器人：定时盯着一批免费资源来源，
有新东西就第一时间通过 Telegram 推给你。

## 它盯什么（全部公开来源，不需要任何登录）

| 来源 | 盯什么 | 发现类型 |
|---|---|---|
| 9 个订阅仓库（Au1rxx、OgdenThomas、oversizexl、0xRadikal、wzmwayne、node-sub-zixf、Barabama、igareck、aneek0 —— 即 node-pipeline 在用的那批源） | GitHub 最新提交 | 仓库更新 |
| chen08209/FlClash、MetaCubeX/mihomo | GitHub 新 release | 新版本 |
| Hax 建机页 https://hax.co.id/create-vps/ | Data Center 下拉出现新机房（= 疑似放库存） | 库存信号 |
| 小何的博客 blog.imxiaohe.com | 新文章（走 Blogger 官方 JSON feed） | 新文章 |

说明：
- 每个来源第一次扫描只记基线、不报，之后的变化才算「新发现」，不会一上来刷屏。
- Hax 页面常有 Cloudflare 人机验证，静态抓取有时只能拿到验证页；这时该源会
  如实标记为「被 Cloudflare 挡住」，下一轮（30 分钟后）自动重试，不会误报。

## 机器人怎么用

机器人用长轮询（getUpdates）工作，不需要公网入站，放在任何沙盒里都能跑。

- `/start` —— 把你登记为推送目标（自动写入 chat_id.txt），之后有新发现主动推给你
- `/latest` —— 返回最近 10 条新发现
- `/status` —— 返回每个监控源的最后检查时间和状态

## 本地文件

| 文件 | 作用 |
|---|---|
| `radar_bot.py` | 主脚本（纯 Python 标准库，无第三方依赖） |
| `bot_token.txt` | Bot Token（BotFather 给的），**不要提交进仓库** |
| `chat_id.txt` | 推送目标 chat id，发 /start 后自动生成，**不要提交进仓库** |
| `state.json` | 各来源的已见状态（提交 SHA / 版本 / 已见文章等），运行时自动生成 |
| `findings.jsonl` | 全部新发现，一行一条 JSON，只追加 |
| `digest.html` | 附带产物：最近 30 天发现的本地汇总页，每轮扫描后自动重生成 |

`bot_token.txt` 或 `chat_id.txt` 缺失时进入**本地测试模式**：照常扫描、
写 findings.jsonl、把「本应推送的内容」打印到控制台，不报错退出。

## 运行

```bash
python radar_bot.py          # 常驻：机器人长轮询 + 每 30 分钟扫一轮
python radar_bot.py --once   # 只扫一轮就退出（测试用）
```

轮询节奏：30 分钟一轮；GitHub 用未登录公开 API（限额 60 次/小时），
一轮只用 11 次，远在限额内。

部署到 Altare py-box 的具体步骤见 [DEPLOY.md](DEPLOY.md)。
