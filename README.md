# sgcTrader

sgcTrader is a trading terminal for crypto exchanges on Windows, written in Delphi. It shows charts, an order book with a DOM ladder, recent trades, a watchlist, an order entry panel and your account, all in one dockable workspace. It trades spot markets and linear perpetual futures, and a built-in paper broker lets you try it on live market data without an exchange account.

sgcTrader is free. The exchange connections are built with [sgcWebSockets](https://www.esegece.com/products/websockets) and the user interface with [sgcUI](https://www.esegece.com/products/sgcui).

## Features

- Charts with the intervals 1m, 5m, 15m, 1h, 4h and 1D, the chart types Candles, OHLC, Line and Heikin-Ashi, nine indicators and drawing tools.
- Trading from the chart: Ctrl+click or the context menu places an order at the price under the cursor, dragging an order line amends the order, its cancel box cancels it, and take profit and stop loss come from the position line.
- Order book with depth chart and a DOM ladder that shows your open orders, a trades tape and a watchlist.
- Order entry with Market, Limit, Stop, Stop limit, Take profit and TP limit orders, GTC, IOC, FOK and Post only, reduce only, leverage and margin mode.
- Account panel with positions, open orders, order history, fills and balances.
- Risk limits, confirmations, a double submit lock and Lock trading.
- Command palette (Ctrl+K) and configurable hotkeys.
- Workspace presets Classic, Pro, Scalper and Futures, saved workspaces, dark and light themes.
- API keys are kept in the Windows Credential Manager only, never in a settings file or a log.
- Two downloads, both digitally signed: an installer (recommended) and a zip.

## Venues

| Broker id | Venue | Testnet or demo |
|---|---|---|
| `binance`, `binance_spot` | Binance spot | Yes |
| `binance_usdm` | Binance USD-M futures | Yes |
| `okx` | OKX, spot and swap of the unified account | Yes, OKX demo trading |
| `bybit` | Bybit | Yes |
| `coinbase` | Coinbase Advanced Trade, spot only | No |
| `kucoin` | KuCoin, spot and USDT perpetuals of a Classic account | No |
| `kraken` | Kraken Spot | No |
| `kraken_futures` | Kraken Futures, PF_ linear perpetuals | No |
| `gate` | Gate | Yes |
| `deribit` | Deribit | Yes |
| `bitget` | Bitget | Yes |

The paper broker needs no account: it fills your orders against the live public market data of one of these venues.

## Install

Two downloads, both digitally signed by eSeGeCe:

- **Installer (recommended):** https://download.esegece.com/sgcTrader_setup.exe. It installs for the current user into `%LOCALAPPDATA%\Programs\eSeGeCe\sgcTrader` with no administrator rights, or for all users into `C:\Program Files\eSeGeCe\sgcTrader`. It adds a Start menu shortcut, installs no service and changes no firewall rule.
- **Zip:** https://download.esegece.com/sgcTrader.zip. It holds `sgcTrader.exe` and `EULA.txt`. Unzip it into any folder and run `sgcTrader.exe`.

## Getting started

1. Start sgcTrader. It opens on the paper broker with live public market data, so you can try every panel without keys.
2. Press Ctrl+K to pick a symbol, an interval or a command.
3. To trade on a venue, open Settings (Ctrl+Shift+O), select the Brokers page and click Add. Choose the broker id, give the profile a name, switch Testnet or demo on or off, and type the API key and secret (and the passphrase for venues that ask for one). Use keys with read and trade permissions only, never with withdrawal permission, and start on the testnet or demo account of the venue.

## Keyboard shortcuts

| Shortcut | Command |
|---|---|
| Ctrl+K | Command palette |
| Ctrl+1 to Ctrl+4 | Workspace: Classic, Pro, Scalper, Futures |
| Ctrl+Shift+S | Save workspace as |
| Ctrl+Shift+R | Reset layout |
| Ctrl+Shift+T | Toggle dark or light theme |
| Ctrl+Shift+N | Show notifications |
| Ctrl+Shift+O | Settings |
| Ctrl+Shift+L | Lock trading |

In the chart, Ctrl+click places a limit order, Del removes a drawing and Home centres the order book ladder. Buy at ask, Sell at bid, Cancel all orders, Flatten position and Unlock trading have no default shortcut: bind them on the Hotkeys page of Settings or run them from the command palette.

## Data files

sgcTrader keeps the data of every Windows user (settings, workspaces, logs, crash dumps and caches) in `%LOCALAPPDATA%\sgcTrader`. Uninstalling keeps that folder, so a later install picks it up again. API keys live in the Windows Credential Manager.

## Building

Requirements:

- Delphi 13 (RAD Studio 13, Studio 37.0) with the Win64 compiler. Win32 builds too.
- The source code of [sgcWebSockets](https://www.esegece.com/products/websockets) and [sgcUI](https://www.esegece.com/products/sgcui), version 2026.12.0 or later. Both are commercial products of eSeGeCe and are not part of this repository. A trial or community edition source is not supported.

The project `App\Trader\sgcTrader.dproj` finds the two libraries through two environment variables:

| Variable | Folder |
|---|---|
| `SGCWS_SOURCE` | the sgcWebSockets `Source` folder (it holds `sgcVer.inc` and `sgcWebSocket.pas`) |
| `SGCUI_SOURCE` | the sgcUI `Source` folder (it holds `sgcVer.inc` and `sgcUI_Const.pas`) |

In the IDE, set both as Windows user environment variables before starting RAD Studio, or in Tools, Options, IDE, Environment Variables. Then open `App\Trader\sgcTrader.dproj` and build the Release configuration for Win64.

From a command prompt:

```
call "C:\Program Files (x86)\Embarcadero\Studio\37.0\bin\rsvars.bat"
set SGCWS_SOURCE=C:\Components\sgcWebSockets\Source
set SGCUI_SOURCE=C:\Components\sgcUI\Source
msbuild App\Trader\sgcTrader.dproj /t:Build /p:Config=Release /p:Platform=Win64
```

The executable goes to `bin\Win64\Release\sgcTrader.exe`.

Layout: `App\Trader` holds the application and its UI units, `Source` the engine, the broker adapters and the paper broker.

## Trading risk

sgcTrader is a software tool. It does not give investment, financial or trading advice. Trading crypto assets and derivatives carries a high risk of loss. You alone decide every order and you are responsible for every order the software sends on your behalf. Always check your positions and orders on the venue, and test with the paper broker or a venue testnet before trading real funds.

## License

The source code in this repository is released under the [MIT License](LICENSE). The compiled application in the downloads comes with the licence in its `EULA.txt`, which also covers the sgcWebSockets and sgcUI code compiled into it. The application icon is not covered by the MIT License.

## Requirements

- 64 bit Windows 10 or Windows 11.

Copyright (C) 2026 eSeGeCe, https://www.esegece.com
