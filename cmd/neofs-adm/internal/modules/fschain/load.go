package fschain

import (
	"fmt"
	"math/big"

	"github.com/google/uuid"
	"github.com/nspcc-dev/neo-go/pkg/config"
	"github.com/nspcc-dev/neo-go/pkg/neorpc/result"
	"github.com/nspcc-dev/neo-go/pkg/rpcclient/invoker"
	"github.com/nspcc-dev/neo-go/pkg/util"
	"github.com/nspcc-dev/neo-go/pkg/vm/stackitem"
	cnrrpc "github.com/nspcc-dev/neofs-contract/rpc/container"
	"github.com/nspcc-dev/neofs-contract/rpc/nns"
	statsrpc "github.com/nspcc-dev/neofs-contract/rpc/statistics"
	"github.com/nspcc-dev/neofs-node/cmd/neofs-adm/internal/modules/n3util"
	cid "github.com/nspcc-dev/neofs-sdk-go/container/id"
	"github.com/spf13/cobra"
	"github.com/spf13/viper"
)

var (
	reportsCmd = &cobra.Command{
		Use:   "load-report",
		Short: "Inspect storage load reports",
		PersistentPreRun: func(cmd *cobra.Command, _ []string) {
			_ = viper.BindPFlag(endpointFlag, cmd.Flags().Lookup(endpointFlag))
		},
		RunE: reportsFunc,
		Args: cobra.NoArgs,
	}
)

func reportsFunc(cmd *cobra.Command, _ []string) error {
	cIDString, err := cmd.Flags().GetString(containerIDFlag)
	if err != nil {
		panic(fmt.Errorf("reading %s flag: %w", containerIDFlag, err))
	}
	var cID cid.ID
	err = cID.DecodeString(cIDString)
	if err != nil {
		return fmt.Errorf("invalid container ID: %w", err)
	}

	c, err := n3util.GetN3Client(viper.GetViper())
	if err != nil {
		return fmt.Errorf("can't create N3 client: %w", err)
	}

	inv := invoker.New(c, nil)
	nnsReader, err := nns.NewInferredReader(c, inv)
	if err != nil {
		return fmt.Errorf("can't find NNS contract: %w", err)
	}
	targetHash, useStats, err := resolveStatisticsTarget(inv, nnsReader)
	if err != nil {
		return err
	}

	var (
		sID  uuid.UUID
		iter result.Iterator
	)
	if useStats {
		sID, iter, err = statsrpc.NewReader(inv, targetHash).IterateContainerReports(util.Uint256(cID))
	} else {
		sID, iter, err = cnrrpc.NewReader(inv, targetHash).IterateReports(util.Uint256(cID))
	}
	if err != nil {
		return fmt.Errorf("iterator expansion: %w", err)
	}
	defer func() {
		if sID != uuid.Nil {
			_ = inv.TerminateSession(sID)
		}
	}()

	items := make([]stackitem.Item, 0)
	for {
		ii, err := inv.TraverseIterator(sID, &iter, config.DefaultMaxIteratorResultItems)
		if err != nil {
			return fmt.Errorf("iterator traversal; session: %s, error: %w", sID, err)
		}

		if len(ii) == 0 {
			break
		}

		items = append(items, ii...)
	}
	if len(items) == 0 {
		cmd.Println("No reports found")
		return nil
	}

	for i, item := range items {
		var (
			pubKey          fmt.Stringer
			containerSize   *big.Int
			numberOfObjects *big.Int
			lastUpdateEpoch *big.Int
			numberOfReports *big.Int
		)
		if useStats {
			var r statsrpc.StatisticsContainerNodeReport
			if err := r.FromStackItem(item); err != nil {
				return fmt.Errorf("reading %d stackitem as a raw node report: %w", i, err)
			}
			pubKey, containerSize, numberOfObjects, lastUpdateEpoch, numberOfReports = r.PublicKey, r.ContainerSize, r.NumberOfObjects, r.LastUpdateEpoch, r.NumberOfReports
		} else {
			var r cnrrpc.ContainerNodeReport
			if err := r.FromStackItem(item); err != nil {
				return fmt.Errorf("reading %d stackitem as a raw node report: %w", i, err)
			}
			pubKey, containerSize, numberOfObjects, lastUpdateEpoch, numberOfReports = r.PublicKey, r.ContainerSize, r.NumberOfObjects, r.LastUpdateEpoch, r.NumberOfReports
		}

		cmd.Printf("Report #%d:\n  Reporter's pubic Key: %s:\n", i, pubKey)
		cmd.Printf("  Size: %d\n", containerSize)
		cmd.Printf("  Objects: %d\n", numberOfObjects)
		cmd.Printf("  Update epoch: %d\n", lastUpdateEpoch)
		cmd.Printf("  Reports number: %d\n", numberOfReports)
		if i != len(items)-1 {
			cmd.Println()
		}
	}

	return nil
}

var loadSummaryCmd = &cobra.Command{
	Use:     "load-summary",
	Example: "load-summary -- [<cid>]",
	Short:   "Get container load summary",
	PersistentPreRun: func(cmd *cobra.Command, _ []string) {
		_ = viper.BindPFlag(endpointFlag, cmd.Flags().Lookup(endpointFlag))
	},
	RunE: loadSummaryFunc,
	Args: cobra.RangeArgs(0, 1),
}

func loadSummaryFunc(cmd *cobra.Command, args []string) error {
	var cID cid.ID
	if len(args) > 0 {
		err := cID.DecodeString(args[0])
		if err != nil {
			return fmt.Errorf("invalid container ID: %w", err)
		}
	}

	c, err := n3util.GetN3Client(viper.GetViper())
	if err != nil {
		return fmt.Errorf("can't create N3 client: %w", err)
	}

	inv := invoker.New(c, nil)
	nnsReader, err := nns.NewInferredReader(c, inv)
	if err != nil {
		return fmt.Errorf("can't find NNS contract: %w", err)
	}
	targetHash, useStats, err := resolveStatisticsTarget(inv, nnsReader)
	if err != nil {
		return err
	}

	if cID.IsZero() {
		var (
			sID  uuid.UUID
			iter result.Iterator
		)
		if useStats {
			sID, iter, err = statsrpc.NewReader(inv, targetHash).IterateAllContainerReportSummaries()
		} else {
			sID, iter, err = cnrrpc.NewReader(inv, targetHash).IterateAllReportSummaries()
		}
		if err != nil {
			return fmt.Errorf("failed to open session: %w", err)
		}
		defer func() {
			if sID != uuid.Nil {
				_ = inv.TerminateSession(sID)
			}
		}()

		for {
			ii, err := inv.TraverseIterator(sID, &iter, config.DefaultMaxIteratorResultItems)
			if err != nil {
				return fmt.Errorf("iterator traversal; session: %s, error: %w", sID, err)
			}

			if len(ii) == 0 {
				break
			}

			for _, i := range ii {
				kv := i.Value().([]stackitem.Item)

				cidRaw, err := kv[0].TryBytes()
				if err != nil {
					return fmt.Errorf("summary's container ID is not bytes: %w", err)
				}
				cID, err = cid.DecodeBytes(cidRaw)
				if err != nil {
					return fmt.Errorf("invalid container ID: %w", err)
				}

				var numberOfObjects, containerSize *big.Int
				if useStats {
					var sum statsrpc.StatisticsContainerNodeReportSummary
					if err = sum.FromStackItem(kv[1]); err != nil {
						return fmt.Errorf("decoding summary: %w", err)
					}
					numberOfObjects, containerSize = sum.NumberOfObjects, sum.ContainerSize
				} else {
					var sum cnrrpc.ContainerNodeReportSummary
					if err = sum.FromStackItem(kv[1]); err != nil {
						return fmt.Errorf("decoding summary: %w", err)
					}
					numberOfObjects, containerSize = sum.NumberOfObjects, sum.ContainerSize
				}

				cmd.Printf("%s: Number of objects: %d, container size: %d\n", cID, numberOfObjects, containerSize)
			}
		}
	} else {
		var numberOfObjects, containerSize *big.Int
		if useStats {
			sum, err := statsrpc.NewReader(inv, targetHash).GetContainerNodeReportSummary(util.Uint256(cID))
			if err != nil {
				return fmt.Errorf("rpc call: %w", err)
			}
			numberOfObjects, containerSize = sum.NumberOfObjects, sum.ContainerSize
		} else {
			sum, err := cnrrpc.NewReader(inv, targetHash).GetNodeReportSummary(util.Uint256(cID))
			if err != nil {
				return fmt.Errorf("rpc call: %w", err)
			}
			numberOfObjects, containerSize = sum.NumberOfObjects, sum.ContainerSize
		}
		cmd.Printf("Number of objects: %d, container size: %d\n", numberOfObjects, containerSize)
	}

	return nil
}
