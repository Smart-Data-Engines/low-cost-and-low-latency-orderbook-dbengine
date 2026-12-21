#pragma once

#include "orderbook/logger.hpp"

#include <stdexcept>
#include <string_view>

namespace ob {

// Version vectors persist the symbol.exchange key. Splitting at its last dot must recover
// the original pair, even for symbols such as BRK.B (#169).
inline constexpr char kDottedExchange[] = "exchange names cannot contain a dot";

inline bool dotted_exchange(std::string_view exchange) {
    if (exchange.find('.') == std::string_view::npos) return false;
    OB_LOG_DEBUG("instrument", "Refusing an instrument: %s", kDottedExchange);
    return true;
}

// No safe reinterpretation of a segment or an uncheckpointed record written by an older node.
[[noreturn]] inline void refuse_stored_exchange(const char* source) {
    OB_LOG_ERROR("instrument", "Cannot open %s: %s. Rebuild from the original feed with unique "
                               "exchange names before upgrading", source, kDottedExchange);
    throw std::runtime_error(kDottedExchange);
}

} // namespace ob
