#pragma once

#include "orderbook/logger.hpp"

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

} // namespace ob
