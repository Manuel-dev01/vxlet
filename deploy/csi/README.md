# PersistentVolumeClaims and VolumeSnapshots

vxlet serves a CSI driver, `vxlet.dev`, on the socket `/run/vxlet/csi.sock`. The parts that watch Kubernetes and call it are the CSI project's own: `csi-provisioner` for claims, `csi-snapshotter` and `snapshot-controller` for snapshots, `csi-resizer` for claims that grow. They run on the host beside vxlet, because pods cannot reach vxlet's socket. There is no node part: vxlet makes a pod's machine with its disks.

**1. The snapshot CRDs, then the classes**

```bash
kubectl apply -k "https://github.com/kubernetes-csi/external-snapshotter/client/config/crd?ref=v8.7.1"
kubectl wait --for=condition=Established --timeout=60s crd/volumesnapshotclasses.snapshot.storage.k8s.io crd/volumesnapshots.snapshot.storage.k8s.io crd/volumesnapshotcontents.snapshot.storage.k8s.io
kubectl apply -f deploy/csi/
```

**2. The four programs.** They are released as images, each with one static binary in it.

```bash
sudo mkdir -p /usr/local/lib/vxlet
for image in csi-provisioner:v6.4.1 csi-snapshotter:v8.7.1 snapshot-controller:v8.7.1 csi-resizer:v2.3.1; do
  name=${image%:*}
  id=$(podman create registry.k8s.io/sig-storage/$image)
  podman cp $id:/$name /tmp/$name && podman rm $id
  sudo install -m 755 /tmp/$name /usr/local/lib/vxlet/ && rm /tmp/$name
done
```

**3. The kubeconfig and the units.** The kubeconfig opens the whole cluster, so only root may read it.

```bash
sudo install -d -m 755 /etc/vxlet
sudo install -m 600 ~/.kube/config-vxlet-dev /etc/vxlet/kubeconfig
sudo install -m 644 deploy/csi/*.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now vxlet-csi-provisioner vxlet-csi-snapshotter vxlet-snapshot-controller vxlet-csi-resizer
```

vxlet makes the socket for its own user alone. Its service does not run as root, so `/run/vxlet` has to be made for it: `RuntimeDirectory=vxlet` and `RuntimeDirectoryMode=0700` in `vxlet.service` do that.

**What a volume is.** A disk with an ext4 file system, for one pod at a time (`ReadWriteOnce`). Raw block volumes, other file systems, mount options and shared access modes are refused when the claim is made, and the claim's events say why. Sizes are rounded up to a whole MiB. A claim's disk is removed with the claim unless its class or its PersistentVolume says `Retain`.
