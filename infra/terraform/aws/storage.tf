# Default StorageClass: every PersistentVolumeClaim without an explicit class gets an
# encrypted gp3 EBS volume. WaitForFirstConsumer delays creating the volume until a pod
# using it is scheduled, so the volume is created in that pod's AZ.
resource "kubernetes_storage_class_v1" "gp3" {
  metadata {
    name = "gp3"
    annotations = {
      "storageclass.kubernetes.io/is-default-class" = "true"
    }
  }

  storage_provisioner    = "ebs.csi.aws.com"
  volume_binding_mode    = "WaitForFirstConsumer"
  reclaim_policy         = "Delete"
  allow_volume_expansion = true

  parameters = {
    type                        = "gp3"
    encrypted                   = "true"
    "csi.storage.k8s.io/fstype" = "ext4"
  }

  # The cluster, its nodes and the EBS CSI add-on must exist first, and on destroy this
  # class is removed before the cluster.
  depends_on = [module.eks]
}
