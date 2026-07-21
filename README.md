# Route Job Scheduler

调度器从路线管理接口分页获取路线，并保证最多同时运行配置数量的
Kubernetes worker Job。每个 worker 通过环境变量获得 `ROUTE_ID`、
`ROUTE_NAME`、`ROUTE_DETAIL_URL` 和 `OUTPUT_DIR`。

## 本地测试

```bash
python -m pip install -r requirements-dev.txt
pytest
```

本地连接测试集群时，程序会读取 kubeconfig：

```bash
python main.py --config config.json --task-id smoke-test-001
```

重复使用相同的 `task-id` 会查询并接续已有 Job，不会重复创建已经存在的路线。

## 构建并推送到 JFrog

先将示例地址替换为公司的 JFrog Docker Registry：

```bash
docker build -t jfrog.example.com/route-manager/route-job-scheduler:latest .
docker push jfrog.example.com/route-manager/route-job-scheduler:latest
```

源码保存在 Git 仓库，JFrog 中保存构建后的 scheduler 和 worker 镜像。

## 集群部署

修改 `config.json` 中的 namespace、镜像、并发数、PVC 和命令，然后创建配置：

```bash
kubectl -n default create configmap route-job-scheduler-config \
  --from-file=config.json=config.json \
  --dry-run=client -o yaml | kubectl apply -f -
kubectl apply -f deploy/rbac.yaml
kubectl create -f deploy/scheduler-job.yaml
```

私有 JFrog Registry 需要预先创建 `jfrog-registry-secret`。API Token、对象存储
密钥等敏感信息应使用 Kubernetes Secret，不应写入 `config.json`。

`scheduler-job.yaml` 使用 `generateName`，因此应通过 `kubectl create` 手动启动，
而不是通过 `kubectl apply` 重复更新。
