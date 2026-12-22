# From a fresh server to a ready k3s

For Ubuntu 26.04 with KVM, as a user with passwordless `sudo`. Every script takes `--help` and is safe to run again. Steps 1 to 4 are done once.

**1. Tools and the repository**

```bash
sudo apt-get update && sudo apt-get install -y git gh jq curl openssl python3 podman
curl -fsSL https://go.dev/dl/go1.27.5.linux-amd64.tar.gz | sudo tar -C /usr/local -xz
K=https://dl.k8s.io/release/v1.37.4/bin/linux/amd64/kubectl
curl -fsSLO $K && echo "$(curl -fsSL $K.sha256)  kubectl" | sha256sum -c - && sudo install kubectl /usr/local/bin/ && rm kubectl
echo 'export PATH=$PATH:/usr/local/go/bin:$HOME/.local/bin' >> ~/.bashrc && . ~/.bashrc
git config --global user.name "…"; git config --global user.email "…"
gh auth login -s write:packages && gh repo clone Manuel-dev01/vxlet ~/vxlet && cd ~/vxlet
deploy/preflight.sh                       # goes on only when nothing is missing
```

**2. The relay's image.** It comes before virtax, because adding it later means stopping every machine.

```bash
TAG=v0.1.0; IMAGE=ghcr.io/manuel-dev01/vxlet-kubelet-relay:$TAG      # never reuse a tag
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags "-s -w -X main.version=$TAG" -o out/relay/vxlet ./cmd/vxlet
podman build --platform linux/amd64 -f deploy/relay.Containerfile -t $IMAGE out/relay
gh auth token | podman login ghcr.io -u manuel-dev01 --password-stdin && podman push $IMAGE
```

Make the package public on GitHub (Packages, Package settings), then check that it can be had signed out: `podman logout ghcr.io && podman pull $IMAGE`.

**3. virtax.** The installer works over SSH, here to the server itself.

```bash
[ -f ~/.ssh/id_ed25519 ] || ssh-keygen -t ed25519 -N "" -f ~/.ssh/id_ed25519
cat ~/.ssh/id_ed25519.pub >> ~/.ssh/authorized_keys
IP=$(ip -4 route get 1.1.1.1 | sed -n 's/.* src \([0-9.]*\).*/\1/p'); CARD=$(ip -4 route get 1.1.1.1 | sed -n 's/.* dev \([^ ]*\).*/\1/p')
ssh -o StrictHostKeyChecking=accept-new $USER@$IP sudo -n true
mkdir -p ~/virtax-one && cd ~/virtax-one
R=https://storage.googleapis.com/virtax-releases/releases/0.1.18
curl -fsSLO $R/virtax-install-linux-x86_64 && curl -fsSL $R/SHA256SUMS | grep ' virtax-install-linux-x86_64$' | sha256sum -c -
mv virtax-install-linux-x86_64 virtax-install && chmod +x virtax-install
sed "s/SSH_USER/$USER/; s/SERVER_IP/$IP/g; s/OUTSIDE_CARD/$CARD/" ~/vxlet/deploy/cluster.toml.example > cluster.toml
sed -i '/^# \[\[cluster.host_services\]\]/,/^# config/s/^# //' cluster.toml      # the relay's image exists now
"${EDITOR:-nano}" cluster.toml            # the pool's size, if preflight.sh warned about the disk
./virtax-install up cluster.toml --dry-run && ./virtax-install up cluster.toml
```

Copy `~/virtax-one/.virtax-state` somewhere safe and private: it holds the cluster's keys, and every later `up` needs it.

**4. vx**

```bash
curl -fsSL https://storage.googleapis.com/virtax-releases/install-vx.sh | VIRTAX_VERSION=0.1.18 sh
echo "export VIRTAX_API=$IP; export VIRTAX_API_KEY=\"\$(cat ~/virtax-one/.virtax-state/api-key)\"" >> ~/.bashrc && . ~/.bashrc
vx node list && vx host-service list
```

**5. The relay, then k3s**

```bash
cd ~/vxlet
deploy/relay-check.sh                     # a machine reaches the host's loopback, and not the host
deploy/k3s-up.sh                          # writes ~/.kube/config-vxlet-dev, mode 600
export KUBECONFIG=~/.kube/config-vxlet-dev
kubectl get --raw /readyz
```

`deploy/k3s-down.sh` removes the k3s port, machine and disks, and `--keep-data` leaves the data disk. The API on port 7400 is plaintext with a bearer key: close it to the outside in the provider's firewall.
