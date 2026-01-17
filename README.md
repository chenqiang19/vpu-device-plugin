# vpu-device-plugin

* vpu-device-plugin 将会新增资源 `smarco.com/vpu`。
* 将会扫描获取 `/dev/Plixxxx VPU设备`。

## 构建镜像
```bash
make build-image
```

## 部署
使用 DaemonSet 来部署 `vpu-device-plugin`，以便其能运行到集群中的所有节点上。

```bash
kubectl apply -f deploy/daemonset.yaml
```
检测 Pod 运行情况

```bash
[root@test ~]# kubectl -n kube-system get pod
vpu-device-plugin-xxxx            1/1     Running   0          17s
```

## 测试

查看 node capacity 信息，能够看到新增的资源
```bash
[root@test ~]# kubectl get node argo-1 -oyaml|grep  capacity -A 7
  capacity:
    cpu: "4"
    ephemeral-storage: 20960236Ki
    hugepages-1Gi: "0"
    hugepages-2Mi: "0"
    smarco.com/vpu: "1"
    memory: 8154984Ki
    pods: "110"
```

创建 Pod 申请该资源
```bash
kubectl apply -f deploy/simple-pod.yaml
```
Pod 启动成功

```bash
[root@test ~]# kubectl get po
NAME         READY   STATUS    RESTARTS   AGE
vpu-pod   1/1     Running   0          27s
```

```bash
[root@test ~]# kubectl exec -it vpu-pod  -c vpu-containers -- sh
ls /dev  #可以看到指定数量的VPU数量
```