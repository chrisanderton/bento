package errorhandling

import (
	"sync"

	"github.com/warpstreamlabs/bento/internal/docs"
)

// Compile the stateless rule once. Each call to Spec sets its own default.
var samplingRatioField = sync.OnceValue(func() docs.FieldSpec {
	return docs.FieldFloat(fieldLogSamplingRatio, "Sets the ratio of errored messages within a batch to sample.").
		LinterBlobl(`root = if this < 0 || this > 1 { "batch_proportion should be between 0 and 1." }`)
})

func Spec() docs.FieldSpecs {
	return docs.FieldSpecs{
		docs.FieldString(fieldStrategy, "The error handling strategy.").HasOptions("none", "reject", "retry").HasDefault("none"),
		docs.FieldObject(fieldLog, "Configuration for global logging message-level errors.").WithChildren(
			docs.FieldBool(fieldLogEnabled, "Whether to enable message-level error logging.").HasDefault(false),
			docs.FieldBool(fieldLogAddPayload, "Whether to add a failed message payload to an error log.").HasDefault(false),
			samplingRatioField().HasDefault(1),
		),
	}
}
