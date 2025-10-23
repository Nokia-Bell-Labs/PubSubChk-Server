package tracetest

const (
	ConnectStarted                      uint32 = 1
	ConnackRcvd                         uint32 = 3
	ConnectDone                         uint32 = 2
	PublishStarted                      uint32 = 4 //ok
	PublishSent                         uint32 = 5
	PublishDone                         uint32 = 6
	SubscribeStarted                    uint32 = 7
	SubscribeDone                       uint32 = 8
	PublishRecvStarted                  uint32 = 9
	PublishClockChkStarted              uint32 = 10
	PublishClockChkDone                 uint32 = 11
	PublishSigValidationStarted         uint32 = 12
	PublishSigValidationDone            uint32 = 13
	PubAckSigGenStarted                 uint32 = 14
	PubAckSigGenDone                    uint32 = 15
	PubAckSent                          uint32 = 16
	PublishRecvDone                     uint32 = 17
	LookupStarted                       uint32 = 18
	LookupReceivedFromBroker            uint32 = 19
	LookupRootRequestStarted            uint32 = 20
	LookupRootRequestReceived           uint32 = 21
	LookupProofValidationStarted        uint32 = 22
	LookupProofValidationDone           uint32 = 23
	LookupDone                          uint32 = 24
	MultiAckStarted                     uint32 = 25
	MultiAckReceivedFromBroker          uint32 = 26
	MultiAckPubkeyRequestStarted        uint32 = 27
	MultiAckPubkeyRequestReceived       uint32 = 28
	MultiAckValidationStarted           uint32 = 29
	MultiAckValidationDone              uint32 = 30
	MultiAckDone                        uint32 = 31
	PingReqStarted                      uint32 = 32
	PingReqDone                         uint32 = 33
	PublishChkMetadataGenerationStarted uint32 = 34
	PublishChkMetadataGenerationDone    uint32 = 35
	PublishPubackReceived               uint32 = 36
	SubscribeSent                       uint32 = 37
	SubscribeReceived                   uint32 = 38
	SubscribeFetchMetadataStarted       uint32 = 39
	SubscribeFetchMetadataDone          uint32 = 40
	PublishRecvChkMetadataStarted       uint32 = 41
	PublishRecvChkMetadataDone          uint32 = 44
	PublishFired                        uint32 = 0
	PublishDropped                      uint32 = 42
	PublishSkipped                      uint32 = 43
)

func CodeToString(code uint32) string {
	switch code {
	case ConnectStarted:
		return "ConnectStarted"
	case ConnackRcvd:
		return "ConnackRcvd"
	}
	return "Unknown"
}
