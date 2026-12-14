# GeoPulse AWS foundation (Stage 1)

This folder creates the AWS base for GeoPulse: a network (VPC), an EKS Kubernetes
cluster, worker nodes, disk support and image registries. It deploys no GeoPulse
application yet.

There are two Terraform "stacks" (folders Terraform runs in):

| Stack | Folder | Lifetime | Contains |
|---|---|---|---|
| bootstrap | `bootstrap/` | Created **once**, never destroyed | S3 bucket for Terraform state; $20 and $50 monthly budget alerts |
| main | this folder | Created at the **start** of each session, destroyed at the **end** | VPC, NAT gateway, EKS 1.36, node groups, add-ons, gp3 StorageClass, ECR repositories |

**Rules for yourself:** never commit `terraform.tfvars`, `backend.hcl`, `*.tfstate`
or kubeconfig files (`.gitignore` already blocks them). Never put access keys in
any file; Terraform uses your `aws login` session.

All commands are for PowerShell, run from the repository root unless stated.

---

## a) One-time setup

**1. Sign in and check who you are.** The `Arn` must end in `:user/geopulse-admin`,
not `:root`.

```powershell
aws login
aws sts get-caller-identity
```

**2. Create the state bucket and budgets (bootstrap stack).**

```powershell
cd infra\terraform\aws\bootstrap
Copy-Item terraform.tfvars.example terraform.tfvars
notepad terraform.tfvars          # set budget_email to your address
terraform init
terraform plan -out=tfplan        # read it: expect "9 to add"
terraform apply tfplan
```

**3. Tell the main stack where its state lives.** This writes `backend.hcl`
(git-ignored) in the main folder. It uses ASCII encoding because Terraform cannot
read the UTF-16 files that PowerShell writes by default.

```powershell
terraform output -raw backend_hcl | Set-Content -Encoding ascii ..\backend.hcl
cd ..
terraform init -backend-config=backend.hcl
```

**4. Create your main-stack variables file.**

```powershell
Copy-Item terraform.tfvars.example terraform.tfvars
```

**Keep `bootstrap\terraform.tfstate` safe.** It is the bootstrap stack's only
record (git-ignored, so back it up yourself). If it is lost, the bucket still
works; you would only need `terraform import` to manage the bucket again. The
bucket is protected by `prevent_destroy`, so Terraform refuses to delete it.

---

## b) Start of a session (about 15–20 minutes)

```powershell
cd infra\terraform\aws
aws sts get-caller-identity       # if this fails, run: aws login

# 1. Your public IP changes between networks. Put the current one in terraform.tfvars.
(Invoke-RestMethod https://checkip.amazonaws.com).Trim()
notepad terraform.tfvars          # api_allowed_cidrs = ["<that IP>/32"]

# 2. Preview, then create. Read the plan: about 72 resources to add, 0 to destroy.
terraform plan -out=tfplan
terraform apply tfplan

# 3. Point kubectl at the cluster (writes ~/.kube/config, outside the repo).
Invoke-Expression (terraform output -raw configure_kubectl)

# 4. Nodes: expect 2 core nodes, STATUS Ready, all in us-east-1a.
kubectl get nodes -L topology.kubernetes.io/zone,geopulse.io/pool
kubectl top nodes                 # works once metrics-server is up (may take a minute)

# 5. Storage: expect "gp3 (default)".
kubectl get storageclass
```

**6. Prove that disks work.** The claim (PVC) stays `Pending` until the pod
using it is scheduled; that is normal with `WaitForFirstConsumer`. Then it becomes
`Bound`, and a real gp3 EBS volume exists in us-east-1a.

```powershell
@'
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: gp3-test
spec:
  accessModes: [ReadWriteOnce]
  resources:
    requests:
      storage: 1Gi
---
apiVersion: v1
kind: Pod
metadata:
  name: gp3-test
spec:
  containers:
    - name: test
      image: public.ecr.aws/docker/library/busybox:1.37
      command: ["sh", "-c", "echo ok > /data/ok && cat /data/ok && sleep 3600"]
      volumeMounts:
        - name: data
          mountPath: /data
  volumes:
    - name: data
      persistentVolumeClaim:
        claimName: gp3-test
'@ | kubectl apply -f -

kubectl get pvc gp3-test -w       # wait for STATUS Bound, then Ctrl+C
kubectl logs gp3-test             # prints "ok"
kubectl delete pod gp3-test; kubectl delete pvc gp3-test   # deletes the EBS volume too
```

**Scaling during a session.** `core_desired_size` in `terraform.tfvars` only
applies when the cluster is created; the node group ignores later changes. To
change a running cluster:

```powershell
aws eks list-nodegroups --cluster-name geopulse            # names start with core- / loadgen-
aws eks update-nodegroup-config --cluster-name geopulse --nodegroup-name <core-name> `
  --scaling-config minSize=1,maxSize=4,desiredSize=3
aws eks update-nodegroup-config --cluster-name geopulse --nodegroup-name <loadgen-name> `
  --scaling-config minSize=0,maxSize=1,desiredSize=1      # set back to 0 when the load test ends
```

---

## c) End of a session

Kubernetes can create AWS resources that **Terraform does not know about**: EBS
volumes (from PVCs) and load balancers (from `LoadBalancer` services or ingresses).
Delete them **while the cluster is still running**, so the controllers inside it
clean them up. Otherwise `terraform destroy` can hang, fail, or leave them billing.

```powershell
# 1. See what exists.
kubectl get pvc,svc,ingress -A

# 2. Delete load balancers: every Service of TYPE LoadBalancer, and every Ingress.
kubectl delete ingress --all -A
kubectl get svc -A --field-selector spec.type=LoadBalancer   # delete each one:
# kubectl delete svc <name> -n <namespace>

# 3. Delete your application namespaces; this removes their pods and PVCs.
#    (Example names; never delete kube-system or default.)
# kubectl delete namespace geopulse kafka monitoring

# 4. Wait until no volumes remain.
kubectl get pvc -A                # must be empty
kubectl get pv                    # must be empty (EBS volumes being deleted)

# 5. Destroy the cluster (10–15 minutes). Read the plan: everything "to destroy".
cd infra\terraform\aws
terraform plan -destroy -out=tfplan
terraform apply tfplan
```

If your IP changed since the start of the session, update `api_allowed_cidrs`
and run `terraform apply` before destroying; otherwise Terraform cannot reach the
cluster to delete the StorageClass.

---

## d) After destroy: check for leftovers that still cost money

Run these (all read-only). Each should print nothing, or an empty list.

```powershell
aws eks list-clusters
aws ec2 describe-instances --filters Name=instance-state-name,Values=pending,running `
  --query "Reservations[].Instances[].InstanceId"
aws ec2 describe-volumes --filters Name=status,Values=available `
  --query "Volumes[].[VolumeId,Size,Tags]"                     # unattached EBS volumes
aws ec2 describe-volumes --filters Name=tag:project,Values=geopulse --query "Volumes[].VolumeId"
aws elbv2 describe-load-balancers --query "LoadBalancers[].LoadBalancerName"
aws elb describe-load-balancers --query "LoadBalancerDescriptions[].LoadBalancerName"
aws ec2 describe-nat-gateways --filter Name=state,Values=pending,available `
  --query "NatGateways[].NatGatewayId"
aws ec2 describe-addresses --query "Addresses[].[PublicIp,AllocationId]"   # Elastic IPs
aws logs describe-log-groups --log-group-name-prefix /aws/eks --query "logGroups[].logGroupName"
aws ec2 describe-vpcs --filters Name=tag:project,Values=geopulse --query "Vpcs[].VpcId"
aws ecr describe-repositories --query "repositories[].repositoryName"
```

The state bucket (S3) is not checked above: it is meant to stay.

In the AWS Console, the next day: **Billing and Cost Management → Bills** (or
Cost Explorer, grouped by service) should show charges only for the hours the
cluster ran. Charges appear with a delay of up to 24 hours.

Delete anything you find from the console or the matching `aws ... delete-*`
command. If the VPC is still there, `terraform destroy` probably failed; run it
again and read the error.

---

## e) Cost estimate (us-east-1, on-demand list prices; check current AWS pricing)

| Item | Per hour |
|---|---|
| EKS control plane | $0.100 |
| 2 × m5.xlarge core nodes ($0.192 each) | $0.384 |
| NAT gateway (plus $0.045 per GB of internet traffic it carries) | $0.045 |
| Public IPv4 address for the NAT gateway | $0.005 |
| 2 × 40 GiB gp3 node disks ($0.08 per GiB-month) | ~$0.009 |
| **Running cluster, 2 core nodes** | **~$0.54/h** |
| Each extra core node | +$0.19/h |
| loadgen Spot node, only while scaled to 1 (Spot prices vary) | ~$0.05–0.10/h |

- **Per session:** 4 hours ≈ $2.20, 8 hours ≈ $4.40 (plus a few cents of NAT
  traffic for image pulls).
- **If left running by mistake:** ~$13 per day, ~$395 per month. The budget alerts
  exist for this case.
- **Per month at your pace:** the $20 alert fires after about 37 cluster-hours;
  $50 after about 92.
- **While destroyed:** close to $0. The state bucket holds a few KB (fractions of a
  cent) and budgets are free. ECR repositories are destroyed with the cluster, so
  images must be pushed again each session.

---

## f) Common errors

| Message | Meaning and fix |
|---|---|
| `NoCredentials` / `ExpiredToken` / `The security token included in the request is expired` | Your `aws login` session ended. Run `aws login` and retry. |
| `Backend initialization required` | Run `terraform init -backend-config=backend.hcl` in this folder. |
| `Error acquiring the state lock` | Another Terraform run is using the state, or a run crashed. Wait and retry. Only if you are sure nothing is running: `terraform force-unlock <LOCK_ID>`. |
| kubectl `dial tcp ...: i/o timeout`, or Terraform `context deadline exceeded` on `kubernetes_storage_class_v1` | Your public IP changed and is no longer allowed to reach the API. Update `api_allowed_cidrs`, then `terraform apply`. |
| kubectl `You must be logged in to the server (Unauthorized)` | Expired AWS session (`aws login`), or kubectl points at an old cluster: rerun the `configure_kubectl` command. |
| PVC `Pending` with `waiting for first consumer` | Normal until a pod uses it. If the pod is also Pending, run `kubectl describe pod <name>`. |
| Node group creation fails with `InsufficientInstanceCapacity` / `UnfulfillableCapacity` (Spot) | AWS has no spare capacity of that type in us-east-1a right now. Try later, or add another type to `loadgen_instance_types` (e.g. `c5.xlarge`). |
| Destroy fails with `DependencyViolation` on a subnet, security group or VPC | Something Kubernetes created (load balancer, network interface, volume) still exists. Find and delete it (section d), then rerun destroy. |
| `Instance cannot be destroyed` ... `prevent_destroy` | You tried to destroy the bootstrap bucket. That is blocked on purpose. |
| `docker push` says `tag invalid` / `already exists` | ECR tags are immutable. Push with a new tag (e.g. the git commit SHA). |
| `Error: Invalid value for variable` on `api_allowed_cidrs` | It needs a list like `["203.0.113.10/32"]`; `0.0.0.0/0` is refused. |
