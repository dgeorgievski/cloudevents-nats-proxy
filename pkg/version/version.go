package version

var VERSION = "1.16.15"
var REVISION = "unknown"

// func init() {
// 	info, ok := debug.ReadBuildInfo()
// 	if !ok {
// 		return
// 	}
// 	for _, kv := range info.Settings {
// 		switch kv.Key {
// 		case "vcs.revision":
// 			REVISION = kv.Value
// 		case "vcs.time":
// 			LastCommit, _ = time.Parse(time.RFC3339, kv.Value)
// 		case "vcs.modified":
// 			DirtyBuild = kv.Value == "true"
// 		}
// 	}
// }
