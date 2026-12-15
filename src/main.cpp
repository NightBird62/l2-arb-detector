#include "app/arbitrage_app.hpp"
#include "app/cli.hpp"
#include "engine/config.hpp"

#include <exception>
#include <ios>
#include <iostream>

int main(int argc, char* argv[]) {
    std::ios::sync_with_stdio(false);
    std::ios::sync_with_stdio(false);
    std::cout << std::unitbuf;

    engine::EngineConfig config{};
    switch (app::parse_cli(argc, argv, config)) {
        case app::CliAction::Run:       break;
        case app::CliAction::ExitOk:    return 0;
        case app::CliAction::ExitError: return 1;
    }

    try {
        app::ArbitrageApp application{config};
        return application.run();
    } catch (const std::exception& ex) {
        std::cerr << "[fatal] " << ex.what() << '\n';
        return 1;
    }
}
