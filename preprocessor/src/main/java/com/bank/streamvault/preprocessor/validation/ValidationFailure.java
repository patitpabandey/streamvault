package com.bank.streamvault.preprocessor.validation;

import com.bank.streamvault.preprocessor.model.RejectReason;

/**
 *
 * Outcome of a failed validator: the reject code (Section 7.5) plus a
 * human-readable reason string carried into the reject envelope's
 * reject_reason field (Section 6.3).
 */
public record ValidationFailure(RejectReason code, String reason) {
}
