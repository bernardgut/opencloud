// Copyright 2024-2026 Sekops Sarl
// Author: Bernard Gutermann <bernard.gutermann@sekops.ch>
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package kvfs

// Metrics of the move path.

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// MoveLinkConfirmFailures counts moves refused because the leader read
// confirming the node's origin listing failed; the client retries, the node
// stays as it was.
var MoveLinkConfirmFailures = promauto.NewCounter(prometheus.CounterOpts{
	Name: "kvfs_move_link_confirm_failures_total",
	Help: "Moves refused because the leader read confirming the origin listing failed",
})

// MoveSizeDeltaSkipped counts moves whose origin listing is unknown (an
// id-only reference of a node its own parent does not list, or a direct
// listing the leader contradicted): no size was moved from the old listing;
// where one exists, the reconciler's removal line of it names the parent
// that still counts the size.
var MoveSizeDeltaSkipped = promauto.NewCounter(prometheus.CounterOpts{
	Name: "kvfs_move_size_delta_skipped_total",
	Help: "Moves whose origin listing the leader does not hold; the size delta was not moved",
})
