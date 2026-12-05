# 桥梁结构监测数据总线服务

接收各桥址传感器上报的位移、应变与振动数据，按桥梁分段和采集周期归集，将分析批次结果推送至第三方评估平台。

运行 `make setup` 安装依赖，`make run` 启动服务。OpenAPI 规范位于 `/openapi.json`，交互式接口文档位于 `/docs`。运行 `make test` 检查服务契约。

```sh
curl http://127.0.0.1:8000/api/health
curl -X POST http://127.0.0.1:8000/api/dispatch/jobs -H 'Content-Type: application/json' -d '{"reference":"RADIO-017","message":"发送排期"}'
curl -X POST http://127.0.0.1:8000/api/dispatch/claim -H 'Content-Type: application/json' -d '{"worker":"node-01"}'
curl http://127.0.0.1:8000/api/dispatch/jobs
```

用领取响应中的 `id` 与 `token` 向 `POST /api/dispatch/jobs/{id}/ack` 发送完成回执。租约有效期为 60 秒。重复投递相同编号及内容会返回原记录，编号冲突或租约失效返回 HTTP 409。数据保存在 `backend/runtime/`。`POST /api/intake/{模块}` 按各模块的字段契约登记资料。

## 租约归属与历史经办

每次领取都会生成一条独立租约，重新领取不会覆盖上一位执行者的凭据：

- `GET /api/dispatch/jobs/{id}`：投递详情，含 `lease_history`（每位领取人、领取与到期时间、租约状态）、`events`（领取/过期/确认/查证轨迹）和 `inquiries`。
- 租约过期后投递回到「待领取」，列表 `worker` 为 `null`，不再残留上一位执行者；其领取与到期事实保留在历史经办中。
- `GET /api/dispatch/leases/lookup?token=...`：用领取回执核对当前接手人，返回 `valid`、`is_current`、`worker` 与到期时间。
- `POST /api/dispatch/jobs/{id}/inquiries`：执行者已出站但外部确认暂缺时，凭自己的租约凭据提交查证材料；旧租约也可提交，但不能改动当前接手人的有效租约。
- `POST /api/dispatch/jobs/{id}/inquiries/{查证编号}/follow-up`：当前有效租约的接手人续查该笔材料，重复提交幂等。
- 完成回执幂等：同一有效 `token` 重复确认返回原「已完成」状态与原执行人；过期或他人凭据返回 409，且不影响当前有效租约。

领取、过期与确认会同步镜像到租约登记模块 `dispatch_lease`，可在 `GET /api/dispatch_lease` 按批次与凭据核对实际接手人。
