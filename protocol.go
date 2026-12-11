package pug

import (
	eventsv1 "github.com/pug-sh/sdk-go/gen/sdk/events/v1"
	sdkprofilesv1 "github.com/pug-sh/sdk-go/gen/sdk/profiles/v1"
	activityv1 "github.com/pug-sh/sdk-go/gen/shared/activity/v1"
	insightsv1 "github.com/pug-sh/sdk-go/gen/shared/insights/v1"
	profilesv1 "github.com/pug-sh/sdk-go/gen/shared/profiles/v1"
)

// sdkName names this SDK to CheckCompatibility, and in the compatibility page's links.
const sdkName = "sdk-go"

// The protocol packages the client's operations call, from their generated descriptors.
// requiredMinors, generated from protocol.json, holds each one's minor.
var (
	pkgEvents   = string(eventsv1.File_sdk_events_v1_events_proto.Package())
	pkgIdentify = string(sdkprofilesv1.File_sdk_profiles_v1_profiles_proto.Package())
	pkgProfiles = string(profilesv1.File_shared_profiles_v1_profiles_proto.Package())
	pkgActivity = string(activityv1.File_shared_activity_v1_activity_proto.Package())
	pkgInsights = string(insightsv1.File_shared_insights_v1_insights_proto.Package())
)
