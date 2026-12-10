# 部署到 Altare py-box 的步骤

目标机器：Altare 的 py-box（Generic - Python 模板，新加坡），
地址 sg-sgp05.altare.global:25841。沙盒没有 systemd、没有公网入站，
靠面板的「启动命令」拉起一个常驻进程——正合机器人长轮询的用法。

## 一、先准备好 Bot Token（你自己做，一分钟）

1. 在 Telegram 里找 **@BotFather**，发 `/newbot`，按提示起个名字，
   它会给你一串 Bot Token。
2. 把这串 Token 单独存成一个文件，名字就叫 `bot_token.txt`（内容只有 Token 本身一行）。

> Token 不要发到聊天里、不要提交进任何仓库，只放进沙盒的文件里。

## 二、往 py-box 里传文件

在 Altare 控制台打开 py-box 的「文件管理」（Files），把这 3 个文件传到服务器根目录：

- `radar_bot.py`（主脚本）
- `requirements.txt`（空占位，纯标准库不需要装任何包）
- `bot_token.txt`（第一步准备的）

`chat_id.txt` 不用传——机器跑起来后你发 /start 它会自动生成。
`state.json`、`findings.jsonl`、`digest.html` 也都不用传，运行时自动生成。

## 三、设置启动命令

在 py-box 的「启动」（Startup）设置里，把启动命令改成：

```
python radar_bot.py
```

⚠️ 注意：如果面板的启动设置里是「主文件 / Main File」这种填法
（填一个文件名、命令由模板拼），就把那一栏填成 `radar_bot.py`。
原则只有一个：**面板最终执行的文件名 = 你上传的主脚本文件名 `radar_bot.py`**，
对不上就改成一致，别让它去跑一个不存在的文件。

改完后在控制台点「重启 / Start」，看控制台日志出现：

```
机器人已启动（长轮询）。
[时间] 开始扫描 13 个来源……
```

就说明跑起来了。

## 四、唯一需要你做的动作

打开 Telegram，找到你刚建的 bot，**发一条 `/start`**。

- 它会回复「已登记」，并把你的 chat id 写进 `chat_id.txt`；
- 从这一刻起，有新发现就会主动推送给你；
- 随时可发 `/latest` 看最近发现、`/status` 看各监控源状态。

## 五、怎么确认它一直活着

- 在控制台看进程状态是 Running、日志里每 30 分钟有一轮「开始扫描」；
- 或者直接在 Telegram 里发 `/status`，看「最后检查」时间是不是半小时内。

## 六、常见问题

- **日志里 Hax 一直显示「被 Cloudflare 挡住」**：正常现象，该站对机房 IP
  的验证时好时坏，雷达每轮都会重试；其他 12 个来源不受影响。
- **bot 不回复**：先确认 `bot_token.txt` 在服务器根目录且内容没多余空格；
  再确认进程是 Running。Token 错了日志里会出现轮询报错。
- **想换推送目标**：删掉 `chat_id.txt`，用新的 Telegram 账号给 bot 发 `/start`。
