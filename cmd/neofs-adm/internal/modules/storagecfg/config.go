package storagecfg

const configTemplate = `logger:
  level: info  # logger level: one of "debug", "info" (default), "warn", "error", "dpanic", "panic", "fatal"

node:
  wallet:
    path: {{ .Wallet.Path }}  # path to a NEO wallet; ignored if key is presented
    address: {{ .Wallet.Account }}  # address of a NEO account in the wallet; ignored if key is presented
    password: {{ .Wallet.Password }}  # password for a NEO account in the wallet; ignored if key is presented
  addresses:  # list of addresses announced by Storage node in the Network map
    - {{ .AnnouncedAddress }}
  attributes:  # list of colon-separated key-value attributes
    - UN-LOCODE:{{ .Attribute.Locode }}
  relay: {{ .Relay }}  # start Storage node in relay mode without bootstrapping into the Network map

grpc:
  - endpoint: {{ .Endpoint }}  # endpoint for gRPC server
    tls:{{if .TLSCert}}
      enabled: true  # enable TLS for a gRPC connection (min version is TLS 1.2)
      certificate: {{ .TLSCert }}  # path to TLS certificate
    {{- else }}
      enabled: false # disable TLS for a gRPC connection
    {{- end}}

control:
  authorized_keys:  # list of hex-encoded public keys that have rights to use the Control Service
    {{- range .AuthorizedKeys }}
    - {{.}}{{end}}
  grpc:
    endpoint: {{.ControlEndpoint}}  # endpoint that is listened by the Control Service

fschain:
  dial_timeout: 20s  # timeout for FS chain NEO RPC client connection
  cache_ttl: 15s  # use TTL cache for FS chain GET operations
  endpoints:  # FS chain N3 RPC endpoints
    {{- range .MorphRPC }}
    - wss://{{.}}/ws{{end}}
{{if not .Relay }}
storage:
  shard_defaults: # section with the default shard parameters
    metabase:
      perm: 0644  # permissions for metabase files(directories: +x for current user and group)

    blobstor:
      perm: 0644  # permissions for blobstor files(directories: +x for current user and group)
      depth: 2  # max depth of object tree storage in FS

    gc:
      remover_batch_size: 200  # number of objects to be removed by the garbage collector
      remover_sleep_interval: 5m  # frequency of the garbage collector invocation

  shards:
    - mode: "read-write"  # mode of the shard, must be one of the: "read-write" (default), "read-only"

      metabase:
        path: {{ .MetabasePath }}  # path to the metabase

      blobstor:
        type: fstree  # blobstor type
        path: {{ .BlobstorPath }}  # path to the blobstor
{{end}}`

const (
	neofsMainnetAddress   = "2cafa46838e8b564468ebd868dcafdd99dce6221"
	balanceMainnetAddress = "dc1ec98d9d0c5f9dfade16144defe08cffc5ca55"
	neofsTestnetAddress   = "3c3f4b84773ef0141576e48c3ff60e5078235891"
	balanceTestnetAddress = "54f3bd4dbec6ecd0f5177b5bd86f09043e34d45f"
)

var n3config = map[string]struct {
	MorphRPC        []string
	RPC             []string
	NeoFSContract   string
	BalanceContract string
}{
	"testnet": {
		MorphRPC: []string{
			"rpc1.morph.t5.fs.neo.org:51331",
			"rpc2.morph.t5.fs.neo.org:51331",
			"rpc3.morph.t5.fs.neo.org:51331",
			"rpc4.morph.t5.fs.neo.org:51331",
			"rpc5.morph.t5.fs.neo.org:51331",
			"rpc6.morph.t5.fs.neo.org:51331",
			"rpc7.morph.t5.fs.neo.org:51331",
		},
		RPC: []string{
			"rpc.t5.n3.nspcc.ru:20331",
		},
		NeoFSContract:   neofsTestnetAddress,
		BalanceContract: balanceTestnetAddress,
	},
	"mainnet": {
		MorphRPC: []string{
			"rpc1.morph.fs.neo.org:40341",
			"rpc2.morph.fs.neo.org:40341",
			"rpc3.morph.fs.neo.org:40341",
			"rpc4.morph.fs.neo.org:40341",
			"rpc5.morph.fs.neo.org:40341",
			"rpc6.morph.fs.neo.org:40341",
			"rpc7.morph.fs.neo.org:40341",
		},
		RPC: []string{
			"rpc1.n3.nspcc.ru:10331",
			"rpc2.n3.nspcc.ru:10331",
			"rpc3.n3.nspcc.ru:10331",
			"rpc4.n3.nspcc.ru:10331",
			"rpc5.n3.nspcc.ru:10331",
			"rpc6.n3.nspcc.ru:10331",
			"rpc7.n3.nspcc.ru:10331",
		},
		NeoFSContract:   neofsMainnetAddress,
		BalanceContract: balanceMainnetAddress,
	},
}
