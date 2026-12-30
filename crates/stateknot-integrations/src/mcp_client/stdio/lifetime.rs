// Copyright 2026 StateKnot contributors
// SPDX-License-Identifier: Apache-2.0

// The installed owner and the opt-in client share the hard generation cap.
// Renewing the control lease cannot extend this lifetime.
pub(super) const MAX_GENERATION: std::time::Duration = std::time::Duration::from_secs(35);
