## neofs-cli control metachain rpc

Call Neo RPC method in metadata chain

### Synopsis

Call Neo RPC method in the metadata chain of the container.
Every parameter that is a valid JSON is passed as is, others are passed as
strings. Use quoted JSON string to pass a number as a string.

```
neofs-cli control metachain rpc <method> [<param>...] [flags]
```

### Examples

```
neofs-cli control metachain rpc --cid <CID> getblock 123 true
neofs-cli control metachain rpc --cid <CID> getapplicationlog 0x<hash>
```

### Options

```
      --address string     Address of wallet account
      --cid string         Container ID.
      --endpoint string    Local node control address
  -h, --help               help for rpc
  -t, --timeout duration   Timeout for the operation (default 15s)
  -w, --wallet string      Path to the wallet
```

### Options inherited from parent commands

```
  -c, --config string   Config file (default is $HOME/.config/neofs-cli/config.yaml)
  -v, --verbose         Verbose output
```

### SEE ALSO

* [neofs-cli control metachain](neofs-cli_control_metachain.md)	 - Operations with storage node's metadata chains

