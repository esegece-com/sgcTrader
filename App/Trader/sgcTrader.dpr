program sgcTrader;

{ ***************************************************************************
  sgcTrader: Windows crypto trading terminal.

  written by eSeGeCe
  copyright © 2026
  Email : info@esegece.com
  Web : https://www.esegece.com
  *************************************************************************** }

uses
  Vcl.Forms,
  sgcTrader_UI_Main in 'sgcTrader_UI_Main.pas' {sgcTraderMainForm},
  sgcTrader_UI_Panel in 'sgcTrader_UI_Panel.pas',
  sgcTrader_UI_FrameTick in 'sgcTrader_UI_FrameTick.pas',
  sgcTrader_UI_FrameTick_Logic in 'sgcTrader_UI_FrameTick_Logic.pas',
  sgcTrader_UI_Workspace in 'sgcTrader_UI_Workspace.pas',
  sgcTrader_UI_Chart in 'sgcTrader_UI_Chart.pas' {sgcTraderChartPanel: TFrame},
  sgcTrader_UI_OrderBook in 'sgcTrader_UI_OrderBook.pas' {sgcTraderOrderBookPanel: TFrame},
  sgcTrader_UI_Trades in 'sgcTrader_UI_Trades.pas' {sgcTraderTradesPanel: TFrame},
  sgcTrader_UI_Watchlist in 'sgcTrader_UI_Watchlist.pas' {sgcTraderWatchlistPanel: TFrame},
  sgcTrader_UI_OrderEntry in 'sgcTrader_UI_OrderEntry.pas' {sgcTraderOrderEntryPanel: TFrame},
  sgcTrader_UI_Account in 'sgcTrader_UI_Account.pas' {sgcTraderAccountPanel: TFrame},
  sgcTrader_UI_Commands in 'sgcTrader_UI_Commands.pas',
  sgcTrader_UI_Commands_Symbols in 'sgcTrader_UI_Commands_Symbols.pas',
  sgcTrader_UI_Notify in 'sgcTrader_UI_Notify.pas',
  sgcTrader_UI_Settings in 'sgcTrader_UI_Settings.pas',
  sgcTrader_UI_Chart_Logic in 'sgcTrader_UI_Chart_Logic.pas',
  sgcTrader_UI_Chart_Setup in 'sgcTrader_UI_Chart_Setup.pas',
  sgcTrader_UI_Chart_Indicators in 'sgcTrader_UI_Chart_Indicators.pas',
  sgcTrader_UI_Chart_Drawings in 'sgcTrader_UI_Chart_Drawings.pas',
  sgcTrader_UI_Chart_Orders in 'sgcTrader_UI_Chart_Orders.pas',
  sgcTrader_UI_OrderBook_Logic in 'sgcTrader_UI_OrderBook_Logic.pas',
  sgcTrader_UI_Trades_Logic in 'sgcTrader_UI_Trades_Logic.pas',
  sgcTrader_UI_Watchlist_Logic in 'sgcTrader_UI_Watchlist_Logic.pas',
  sgcTrader_UI_OrderEntry_Logic in 'sgcTrader_UI_OrderEntry_Logic.pas',
  sgcTrader_UI_Account_Logic in 'sgcTrader_UI_Account_Logic.pas',
  {$IFDEF SGC_TRADER_UITEST}sgcTrader_UITest in 'sgcTrader_UITest.pas',{$ENDIF}
  sgcTrader_UI_Main_Logic in 'sgcTrader_UI_Main_Logic.pas',
  sgcBase_Helpers;

{$R *.res}

begin
  // ... the app ships no OpenSSL: sgcCrypto signs natively (the Coinbase
  // ... ES256 JWT and the HMAC of the other venues)
  sgcCryptoBackend := cbNative;
  Application.Initialize;
  Application.MainFormOnTaskbar := True;
  Application.Title := 'sgcTrader';
  Application.CreateForm(TsgcTraderMainForm, sgcTraderMainForm);
  Application.Run;
end.
