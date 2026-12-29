package fschaincontracts

// Various methods of FS chain Container contract.
const (
	PayBalanceMethod               = "settleContainerPayment"
	UnpaidBalanceMethod            = "getUnpaidContainerEpoch"
	CreateContainerV2Method        = "createV2"
	RemoveContainerMethod          = "remove"
	PutContainerEACLMethod         = "putEACL"
	PutContainerReportMethod       = "putReport"
	GetReportsSummaryMethod        = "getNodeReportSummary"
	IterateContainerReportsMethod  = "iterateReports"
	GetTakenSpaceByUserMethod      = "getTakenSpaceByUser"
	GetContainerQuotaMethod        = "containerQuota"
	GetUserQuotaMethod             = "userQuota"
	SetContainerAttributeMethod    = "setAttribute"
	RemoveContainerAttributeMethod = "removeAttribute"
)

// Various methods and constants of FS chain Statistics contract.
const (
	StatisticsMigrationStateMethod     = "migrationState"
	PutStatisticsContainerReportMethod = "putContainerReport"
	GetStatisticsReportsSummaryMethod  = "getContainerNodeReportSummary"

	// StatisticsMigrationDone is returned by [StatisticsMigrationStateMethod]
	// once migration from Container contract has completed
	// (0 = not started, 1 = in progress, 2 = done).
	StatisticsMigrationDone = 2
)

// CreateContainerParams are parameters of [CreateContainerMethod].
type CreateContainerParams struct {
	Container            []byte
	InvocationScript     []byte
	VerificationScript   []byte
	SessionToken         []byte
	DomainName           string
	DomainZone           string
	EnableObjectMetadata bool

	OriginalRequest []byte
}

// RemoveContainerParams are parameters of [RemoveContainerMethod].
type RemoveContainerParams struct {
	ID                 []byte
	InvocationScript   []byte
	VerificationScript []byte
	SessionToken       []byte

	OriginalRequest []byte
}

// PutContainerEACLParams are parameters of [PutContainerEACLMethod].
type PutContainerEACLParams struct {
	EACL               []byte
	InvocationScript   []byte
	VerificationScript []byte
	SessionToken       []byte

	OriginalRequest []byte
}
