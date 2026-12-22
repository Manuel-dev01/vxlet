package node

import (
	"context"
	"crypto/tls"
	"fmt"

	"github.com/virtual-kubelet/virtual-kubelet/node/nodeutil"
	"k8s.io/apiserver/pkg/server/dynamiccertificates"
	"k8s.io/client-go/kubernetes"
)

// TLSConfig is the server side of a kubelet API that shows cert.
//
// It asks a caller for a certificate and does not insist on one, because metrics-server comes with a token
// instead. Who may do what is for Auth to say, so never serve with this alone. NextProtos stays empty, and
// with it nodeutil's server speaks no HTTP/2, over which kubectl exec could not switch protocols.
func TLSConfig(cert *Certificate) *tls.Config {
	return &tls.Config{
		MinVersion:     tls.VersionTLS12,
		ClientAuth:     tls.RequestClientCert,
		GetCertificate: cert.GetCertificate,
	}
}

// Auth decides who may call the kubelet API of a node, as a kubelet with webhook authentication and
// authorization does. Put it around the handler with nodeutil.WithAuth.
//
// A caller shows a client certificate of the cluster's client CA, as the API server does, or a token that the
// API server knows, as metrics-server does. Anybody else is refused with 401. The API server is then asked
// whether the caller may use nodes/proxy, nodes/stats, nodes/metrics or nodes/log of this node, and a no is a
// 403. vxlet's account needs the ClusterRole system:auth-delegator for that.
//
// clientCAFile is the client CA: /var/lib/rancher/k3s/server/tls/client-ca.crt on a k3s server. When empty,
// it is read, and followed, from the ConfigMap kube-system/extension-apiserver-authentication, which the API
// server fills with its --client-ca-file, and which the Role extension-apiserver-authentication-reader opens.
// Until it was read once, no certificate is accepted. The reading ends with ctx.
//
// k3s needs one flag for calls to get here at all: --egress-selector-mode=disabled. In every other mode its
// API server reaches the kubelet port of any node only through the tunnel that the node's k3s agent has
// opened, and it refuses the connection when there is none (k3s pkg/daemons/control/tunnel.go, dialBackend).
// A virtual node has no such agent. Read there; unverified until S4. The API server's own certificate names
// system:apiserver of the group system:masters, which may do everything.
func Auth(ctx context.Context, client kubernetes.Interface, nodeName, clientCAFile string) (nodeutil.Auth, error) {
	type followed interface {
		dynamiccertificates.CAContentProvider
		dynamiccertificates.ControllerRunner
	}
	var ca followed
	var err error
	if clientCAFile != "" {
		ca, err = dynamiccertificates.NewDynamicCAContentFromFile("client-ca", clientCAFile)
	} else {
		ca, err = dynamiccertificates.NewDynamicCAFromConfigMapController("client-ca",
			"kube-system", "extension-apiserver-authentication", "client-ca-file", client)
	}
	if err != nil {
		return nil, fmt.Errorf("the client CA of the kubelet API: %w", err)
	}
	auth, err := nodeutil.WebhookAuth(client, nodeName, func(cfg *nodeutil.WebhookAuthConfig) error {
		cfg.AuthnConfig.Anonymous = nil // nobody
		cfg.AuthnConfig.ClientCertificateCAContentProvider = ca
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("the access rules of the kubelet API: %w", err)
	}
	go ca.Run(ctx, 1)
	return auth, nil
}
