// Package pug is Pug's open-source product analytics SDK for Go: server-side event tracking,
// profile identify, and reads of profiles, activity, and insights.
//
// A [Client] authenticates with a private project API key (prv_…). Ingestion never fails:
// [Client.Track], [Client.TrackWellKnown] and [Client.Identify] validate their input, log and
// drop anything invalid, and hand events and identifies to background senders that batch
// them, so a tracking call can't take down a request path. Properties and traits are typed
// fields such as [String] and [Int], passed in the same list as the call's options. Anything
// that can't be delivered is reported to [Options.OnError].
//
// Reads ([Client.Profiles], [Client.Activity] and [Client.Insights]) run in the caller's
// control flow: they return errors of type [*Error] and are never retried. [errors.Is] matches
// an [*Error] to the sentinel for its status code, such as [ErrNotFound].
//
// Before its first send or read, the client asks the server which protocol versions it serves.
// Against a server that can't serve this release, events and identifies wait in memory and reads
// fail with an [*Error] matching [ErrIncompatible].
//
// Call [Client.Close] on shutdown so queued events and identifies are not lost.
package pug
