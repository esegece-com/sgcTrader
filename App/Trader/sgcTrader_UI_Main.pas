{ ***************************************************************************
  sgcTrader component

  written by eSeGeCe
  copyright © 2026
  Email : info@esegece.com
  Web : https://www.esegece.com
  *************************************************************************** }

unit sgcTrader_UI_Main;

{$I sgcVer.inc}
// The main window: a slim toolbar, the docking workspace and a status bar.
// Settings (theme, accent, frame rate, workspace, window placement, keymap)
// live in %LOCALAPPDATA%\sgcTrader\settings.json, the workspaces in
// %LOCALAPPDATA%\sgcTrader\workspaces\<name>.json, the API keys in the
// Windows Credential Manager.
// Commands: every action is a command of the registry (sgcTrader_UI_Commands)
// with a configurable shortcut; Ctrl+K opens the command palette.
// Command line: /safe starts with the Classic preset and the default window
// placement without reading saved layouts; /shots <folder> (hidden) saves a
// PNG of the window for every preset in dark and light at 1366x768 and
// 1920x1080, then at 1366x768 the command palette with a query, the toasts,
// the inbox and every settings page, the measured idle frame rate in
// tickrate.txt and a Credential Manager round trip of the Brokers page in
// credentials.txt (test prefix sgcTraderShots:, removed after), then exits
// without reading or writing any setting or layout of the user.

interface

uses
  Winapi.Windows, Winapi.Messages, System.SysUtils, System.Classes,
  System.Types, System.IOUtils, System.Generics.Collections, Vcl.Graphics,
  Vcl.Controls, Vcl.Forms, Vcl.Menus,
  // sgc
  sgcUICore_Canvas, sgcUICore_Theme, sgcUICore_Theme_VCL, sgcNavigation_Dock,
  sgcNavigation_Dock_VCL, sgcNavigation_Palette_VCL, sgcToolbar_Model,
  sgcToolbar_VCL, sgcTrader_Settings, sgcTrader_Credentials,
  sgcTrader_UI_Panel, sgcTrader_UI_FrameTick, sgcTrader_UI_Workspace,
  sgcTrader_UI_Commands, sgcTrader_UI_Notify, sgcTrader_Hub, sgcTrader_Log,
  sgcTrader_Types, sgcTrader_UI_Watchlist_Logic,
  sgcTrader_UI_Commands_Symbols,
  sgcTrader_Crash, sgcTrader_Decimal, sgcTrader_UI_OrderBook_Logic,
  sgcNavigation_Dialog, sgcNavigation_Dialog_VCL;

const
  WM_SGC_TRADER_SHOTS = WM_APP + 101;

type
  { the sgcTrader main window }
  TsgcTraderMainForm = class(TForm)
    procedure FormCreate(Sender: TObject);
    procedure FormDestroy(Sender: TObject);
    procedure FormClose(Sender: TObject; var Action: TCloseAction);
    procedure FormShow(Sender: TObject);
    procedure FormKeyDown(Sender: TObject; var Key: Word; Shift: TShiftState);
  private
    FSettings: TsgcTraderSettings;
    FCredentials: TsgcTraderCredentials;
    FFrameTick: TsgcTraderUIFrameTick;
    FHub: TsgcTraderHub;
    FLog: TsgcTraderLog;
    // minidump of an unhandled exception, reports of the handled ones
    FCrash: TsgcTraderCrash;
    // Application.OnException: the last exception reported and its repeats
    FLastError: string;
    FLastErrorMs: Int64;
    FErrorRepeats: Integer;
    // the broker lights of the status bar, one per hub broker
    FStatusKeys: TArray<string>;
    FStatusVersions: TArray<Int64>;
    FStatus: TArray<TsgcTraderHubStatus>;
    FPanels: TObjectList<TsgcTraderPanel>;
    FDock: TsgcVCLDockManager;
    FToolbar: TsgcVCLToolbar;
    FStatusBar: TsgcVCLStatusBar;
    FWorkspaceMenu: TPopupMenu;
    // the broker selector: the active broker of the unlinked panels
    FBrokerMenu: TPopupMenu;
    FBrokerItem: TsgcToolbarItem;
    FSearchItem: TsgcToolbarItem;
    FWorkspaceItem: TsgcToolbarItem;
    FThemeItem: TsgcToolbarItem;
    FBellItem: TsgcToolbarItem;
    FSettingsItem: TsgcToolbarItem;
    FCommands: TsgcTraderCommands;
    FSymbolIndex: TsgcTraderSymbolIndex;
    FSymbolKeys: TArray<string>;
    FSymbolVersions: TArray<Int64>;
    FSymbolLists: TArray<TArray<string>>;
    FSymbolPollMs: Int64;
    FWatchAge: TDateTime;
    FWatchItems: TsgcTraderWatchItems;
    FPalette: TsgcVCLCommandPalette;
    FNotifier: TsgcTraderNotifier;
    FDark: Boolean;
    FSafe: Boolean;
    FShotsFolder: string;
    FWorkspace: string;
    FPreset: TsgcTraderPreset;
    FLastSecond: Integer;
    procedure DoReadCommandLine;
    function DoAddItem(aKind: TsgcToolbarItemKind;
      const aCaption, aHint: string; aTag: Integer): TsgcToolbarItem;
    procedure DoBuildToolbar;
    procedure DoBuildStatusBar;
    procedure DoBuildDock;
    procedure DoAddPresetCommand(aPreset: TsgcTraderPreset);
    procedure DoBuildCommands;
    procedure DoUpdateSymbolIndex(aRefresh: Boolean);
    procedure DoUpdateWatchItems;
    procedure DoFillSymbols(const aQuery: string; aList: TStrings);
    procedure DoPickSymbol(const aText: string);
    procedure DoBuildPalette;
    procedure DoBuildNotifications;
    function DoHintWithKey(const aHint, aCommandId: string): string;
    procedure DoUpdateShortCutTexts;
    procedure DoAddPanel(aPanel: TsgcTraderPanel; const aName: string;
      aKind: TsgcDockPanelKind; aPlacement: TsgcDockPlacement);
    function DoLinked(aPanel: TsgcTraderPanel): TsgcTraderPanel;
    function DoPanelNames: TArray<string>;
    function DoAccentColor(aDark: Boolean): TsgcUIColor;
    procedure DoApplyTheme(aDark: Boolean);
    procedure DoApplyPreset(aPreset: TsgcTraderPreset);
    procedure DoOpenWorkspace(const aName: string; aReadSaved: Boolean);
    procedure DoSaveWorkspace;
    procedure DoSaveWorkspaceAs;
    procedure DoResetLayout;
    procedure DoShowPalette;
    procedure DoToggleInbox;
    procedure DoOpenSettings;
    procedure DoUnlockTrading;
    procedure DoLockTrading;
    function DoTradeEntry: TsgcTraderPanel;
    function DoCanTradeEntry: Boolean;
    function DoConfirmTrade(const aTitle, aText: string): Boolean;
    procedure DoTradeAtBest(aSide: TsgcTraderSide);
    procedure DoCancelAllOrders;
    procedure DoFlattenPosition;
    procedure DoDefaultPlacement;
    procedure DoLoadPlacement;
    procedure DoSavePlacement;
    procedure DoSaveSettings;
    function DoVersionText: string;
    procedure DoPump(aMs: Integer);
    procedure DoDrawWindows(aBitmap: TBitmap; const aOrigin: TPoint);
    procedure DoSaveShot(const aFileName: string);
    function DoShotName(const aWhat, aTheme: string): string;
    procedure DoRunUIShots;
    procedure DoShotsCredentials;
    procedure DoRunShots;
    procedure OnToolbarItemClick(Sender: TObject; aItem: TsgcToolbarItem);
    procedure OnWorkspaceMenuPopup(Sender: TObject);
    procedure OnWorkspaceMenuClick(Sender: TObject);
    procedure OnAppException(Sender: TObject; E: Exception);
    procedure OnFrameTick(Sender: TObject; aNowMs: Int64);
    procedure DoDrainHub;
    function DoStatusIndex(const aKey: string): Integer;
    function DoStatusLight(const aStatus: TsgcTraderHubStatus)
      : TsgcStatusIndicatorState;
    function DoLightColor(aLight: TsgcStatusIndicatorState): TsgcUIColor;
    procedure DoUpdateBrokerItem;
    { True when the broker of aKey has spot markets: a broker with linear
      perpetuals and no spot (USD-M) starts on the perpetuals }
    function DoHasSpot(const aKey: string): Boolean;
    function DoKnownSymbols(const aKey: string): TArray<string>;
    function DoChartFocused: Boolean;
    procedure OnChartOrderRequest(Sender: TObject; aSide: TsgcTraderSide;
      aOrderType: TsgcTraderOrderType; const aPrice: TsgcTraderDecimal);
    procedure OnBookPricePicked(Sender: TObject;
      const aPrice: TsgcTraderDecimal; aSide: TsgcTraderOBSide);
    procedure DoSetActiveBroker(const aKey: string);
    procedure OnBrokerMenuPopup(Sender: TObject);
    procedure OnBrokerMenuClick(Sender: TObject);
    procedure DoUpdateBrokerStatus;
    procedure OnUnreadChange(Sender: TObject);
    procedure OnPanelNotify(Sender: TObject; aKind: TsgcTraderNotifyKind;
      const aTitle, aText: string);
    procedure WMShots(var aMessage: TMessage); message WM_SGC_TRADER_SHOTS;
  end;

var
  sgcTraderMainForm: TsgcTraderMainForm;

implementation

{$R *.dfm}

uses
  System.StrUtils, System.UITypes, Winapi.DwmApi, Vcl.Dialogs,
  Vcl.Imaging.pngimage,
  sgcTrader_UI_Chart, sgcTrader_UI_OrderBook, sgcTrader_UI_Trades,
  sgcTrader_UI_Watchlist, sgcTrader_UI_OrderEntry, sgcTrader_UI_Account,
  sgcTrader_UI_Settings, sgcTrader_Session, sgcTrader_Broker,
  sgcTrader_UI_Main_Logic;

const
  CS_CMD_BROKER = 1;
  CS_CMD_SEARCH = 2;
  CS_CMD_WORKSPACE = 3;
  CS_CMD_THEME = 4;
  CS_CMD_SETTINGS = 5;
  CS_CMD_BELL = 6;

  CS_MENU_PRESET = 1;
  CS_MENU_SAVED = 2;
  CS_MENU_SAVE_AS = 3;
  CS_MENU_RESET = 4;

  CS_STATUS_CLOCK = 3;
  CS_STATUS_LATENCY = 1;

  // the latency light: green below the first, amber below the second
  CS_LATENCY_OK_MS = 150;
  CS_LATENCY_WARN_MS = 500;

  // the link group of the default panels, driven by the watchlist and the
  // broker selector
  CS_DEFAULT_LINK = tlcBlue;

  CS_BROKER_STATE_NAMES: array [TsgcTraderSessionState] of string = ('Stopped',
    'Connecting', 'Authenticating', 'Syncing', 'Live', 'Degraded');

  CS_PW_RENDERFULLCONTENT = 2;

  // the same UI exception is reported again after this time, counted before
  CS_ERROR_REPEAT_MS = 10000;

  // the open palette reads the instrument registries at most this often
  CS_SYMBOL_POLL_MS = 1000;

  // the bell, U+1F514
  CS_BELL_GLYPH = #$D83D#$DD14;
  // the Credential Manager prefix of a /shots run, never the user's one
  CS_SHOTS_PREFIX = 'sgcTraderShots:';

  { settings paths }
  CS_SET_WORKSPACE = 'ui.workspace';
  CS_SET_WORKSPACES = 'ui.workspaces.';
  CS_SET_WINDOW = 'window.';

function DoPrintWindow(aWnd: HWND; aDC: HDC; aFlags: UINT): BOOL; stdcall;
  external user32 name 'PrintWindow';

{ True when a grid of 64 pixels has one colour }
function DoIsBlank(aBitmap: TBitmap): Boolean;
var
  i, j: Integer;
  vFirst: TColor;
begin
  Result := True;
  vFirst := aBitmap.Canvas.Pixels[0, 0];
  for i := 1 to 8 do
    for j := 1 to 8 do
      if aBitmap.Canvas.Pixels[aBitmap.Width * i div 9,
        aBitmap.Height * j div 9] <> vFirst then
      begin
        Result := False;
        Exit;
      end;
end;

{ building }

procedure TsgcTraderMainForm.FormCreate(Sender: TObject);
var
  vName: string;
begin
  FLastSecond := -1;
  DoReadCommandLine;
  // the app log, rotated in the data folder; a /shots run writes none
  if FShotsFolder = '' then
  begin
    FLog := TsgcTraderLog.Create(TPath.Combine(sgcTraderDataFolder, 'logs'));
    sgcTraderLog.Info('App', 'start %s, data folder %s',
      [DoVersionText, sgcTraderDataFolder]);
    // crash reports and minidumps in <data folder>\crash
    FCrash := TsgcTraderCrash.Create;
    try
      FCrash.Install(sgcTraderDataFolder);
      if FCrash.WasUncleanShutdown then
        sgcTraderLog.Warn('App', 'the previous run did not shut down cleanly');
    except
      on E: Exception do
        sgcTraderLog.Error('App', 'crash handler: %s', [E.Message]);
    end;
    Application.OnException := OnAppException;
  end;
  FSettings := TsgcTraderSettings.Create(sgcTraderDataFolder);
  if FShotsFolder = '' then
  begin
    FCredentials := TsgcTraderCredentials.Create;
    try
      FSettings.Load;
    except
      // settings are a convenience: the defaults are used
    end;
  end
  else
    FCredentials := TsgcTraderCredentials.Create(CS_SHOTS_PREFIX);
  FPanels := TObjectList<TsgcTraderPanel>.Create(True);
  FFrameTick := TsgcTraderUIFrameTick.Create;
  FFrameTick.Hz := FSettings.GetInt(CS_TRADER_SET_FRAME_RATE, 30);
  FFrameTick.OnTick := OnFrameTick;
  // brokers and market data; nothing connects in the screenshot mode
  FHub := TsgcTraderHub.Create;
  if FShotsFolder = '' then
    FHub.LoadFromSettings(FSettings, FCredentials);
  FStatusKeys := FHub.BrokerKeys;
  SetLength(FStatusVersions, Length(FStatusKeys));
  SetLength(FStatus, Length(FStatusKeys));
  sgcTraderLog.Info('App', '%d brokers: %s',
    [Length(FStatusKeys), string.Join(', ', FStatusKeys)]);
  KeyPreview := True;
  sgcUISetApplicationThemePreset(CS_UI_THEME_FLUENT);
  // the default watchlist rows follow the markets of their broker
  sgcTraderWatchHasSpot := DoHasSpot;
  sgcTraderWatchKnown := DoKnownSymbols;
  // the bars first: the dock then takes the client area left
  DoBuildToolbar;
  DoBuildStatusBar;
  DoBuildDock;
  // the default link group starts on the active broker
  if FHub.ActiveBroker <> '' then
    FHub.SetLinkSymbol(CS_DEFAULT_LINK, FHub.ActiveBroker,
      sgcTraderDefaultSymbol(DoHasSpot(FHub.ActiveBroker)));
  DoBuildCommands;
  DoBuildPalette;
  DoBuildNotifications;
  DoUpdateShortCutTexts;
  FDark := not SameText(FSettings.GetStr(CS_TRADER_SET_THEME, 'dark'), 'light');
  DoApplyTheme(FDark);
  if FSafe or (FShotsFolder <> '') then
  begin
    DoDefaultPlacement;
    DoOpenWorkspace(sgcTraderPresetName(tpClassic), False);
  end
  else
  begin
    DoLoadPlacement;
    vName := FSettings.GetStr(CS_SET_WORKSPACE, sgcTraderPresetName(tpClassic));
    if not sgcTraderValidWorkspaceName(vName) then
      vName := sgcTraderPresetName(tpClassic);
    DoOpenWorkspace(vName, True);
  end;
  if FShotsFolder = '' then
    FHub.Start;
  FFrameTick.Start;
end;

procedure TsgcTraderMainForm.FormDestroy(Sender: TObject);
var
  i: Integer;
begin
  sgcTraderWatchHasSpot := nil;
  sgcTraderWatchKnown := nil;
  if FFrameTick <> nil then
    FFrameTick.Stop;
  // the frames have no owner: released here, before the dock goes
  if FDock <> nil then
    for i := 0 to FDock.Panels.Count - 1 do
      FDock.Panels[i].Control := nil;
  FreeAndNil(FPanels);
  // the brokers were stopped (disconnected) in FormClose: freeing them only
  // waits for their threads to end
  if FCommands <> nil then
  begin
    FCommands.SymbolsProvider := nil;
    FCommands.OnSymbol := nil;
  end;
  FreeAndNil(FSymbolIndex);
  FreeAndNil(FHub);
  FreeAndNil(FFrameTick);
  FreeAndNil(FCredentials);
  FreeAndNil(FSettings);
  Application.OnException := nil;
  if FCrash <> nil then
    FCrash.MarkCleanShutdown;
  sgcTraderLog.Info('App', 'exit');
  FreeAndNil(FCrash);
  FreeAndNil(FLog);
end;

procedure TsgcTraderMainForm.FormClose(Sender: TObject;
  var Action: TCloseAction);
begin
  if FShotsFolder <> '' then
    Exit;
  DoSaveWorkspace;
  DoSaveSettings;
  // disconnect every broker with the window already hidden, before the
  // broker destroy of FormDestroy
  Hide;
  if FHub <> nil then
    FHub.Stop;
end;

procedure TsgcTraderMainForm.FormShow(Sender: TObject);
begin
  // the chart has the focus, not the first toolbar button
  if (FPanels.Count > 0) and FPanels[0].CanFocus then
    ActiveControl := FPanels[0];
  if FShotsFolder <> '' then
    PostMessage(Handle, WM_SGC_TRADER_SHOTS, 0, 0);
end;

procedure TsgcTraderMainForm.FormKeyDown(Sender: TObject; var Key: Word;
  Shift: TShiftState);
begin
  // a focused chart keeps Del and Esc for its drawings
  if sgcTraderChartOwnsKey(Key, Shift, DoChartFocused) then
    Exit;
  // KeyPreview: the keymap works whatever docked panel has the focus
  if (FCommands <> nil) and FCommands.HandleKey(Key, Shift,
    sgcTraderFocusIsTyping) then
    Key := 0;
end;

procedure TsgcTraderMainForm.DoReadCommandLine;
var
  i: Integer;
begin
  FSafe := FindCmdLineSwitch('safe', ['/', '-'], True);
  for i := 1 to ParamCount - 1 do
    if SameText(ParamStr(i), '/shots') or SameText(ParamStr(i), '-shots') then
      FShotsFolder := ExpandFileName(ParamStr(i + 1));
end;

function TsgcTraderMainForm.DoAddItem(aKind: TsgcToolbarItemKind;
  const aCaption, aHint: string; aTag: Integer): TsgcToolbarItem;
begin
  Result := FToolbar.Items.Add;
  Result.Kind := aKind;
  Result.Caption := aCaption;
  Result.Hint := aHint;
  Result.Tag := aTag;
end;

procedure TsgcTraderMainForm.DoBuildToolbar;
begin
  FWorkspaceMenu := TPopupMenu.Create(Self);
  FWorkspaceMenu.AutoHotkeys := maManual;
  FWorkspaceMenu.OnPopup := OnWorkspaceMenuPopup;
  FToolbar := TsgcVCLToolbar.Create(Self);
  FToolbar.Parent := Self;
  FToolbar.Align := alTop;
  FToolbar.ShowCaptions := True;
  FToolbar.ShowHint := True;
  FToolbar.AccessibleName := 'Main toolbar';
  FToolbar.OnItemClick := OnToolbarItemClick;
  FBrokerMenu := TPopupMenu.Create(Self);
  FBrokerMenu.AutoHotkeys := maManual;
  FBrokerMenu.OnPopup := OnBrokerMenuPopup;
  FBrokerItem := DoAddItem(tikDropdown, 'No broker',
    'Active broker of the panels without a link colour', CS_CMD_BROKER);
  FBrokerItem.DropdownMenu := FBrokerMenu;
  FBrokerItem.Enabled := Length(FStatusKeys) > 0;
  DoAddItem(tikSeparator, '', '', 0);
  FSearchItem := DoAddItem(tikButton, 'Search', 'Search a symbol or a command',
    CS_CMD_SEARCH);
  DoAddItem(tikSeparator, '', '', 0);
  FWorkspaceItem := DoAddItem(tikDropdown, 'Workspace',
    'Switch, save or reset the workspace', CS_CMD_WORKSPACE);
  FWorkspaceItem.DropdownMenu := FWorkspaceMenu;
  DoAddItem(tikSpacer, '', '', 0);
  FThemeItem := DoAddItem(tikToggle, 'Dark', 'Dark or light theme',
    CS_CMD_THEME);
  FBellItem := DoAddItem(tikButton, '', 'Notifications', CS_CMD_BELL);
  FBellItem.Glyph := CS_BELL_GLYPH;
  FSettingsItem := DoAddItem(tikButton, 'Settings', 'Settings',
    CS_CMD_SETTINGS);
end;

procedure TsgcTraderMainForm.DoBuildStatusBar;
var
  oPanel: TsgcStatusBarPanel;
begin
  FStatusBar := TsgcVCLStatusBar.Create(Self);
  FStatusBar.Parent := Self;
  FStatusBar.Align := alBottom;
  FStatusBar.AccessibleName := 'Status';
  // 0: the connection lights, one per broker later
  oPanel := FStatusBar.Panels.Add;
  oPanel.Kind := spkIndicator;
  oPanel.IndicatorState := sisOff;
  oPanel.Text := 'No broker';
  oPanel.AutoSize := True;
  // 1 (CS_STATUS_LATENCY): the market data latency of the active broker
  oPanel := FStatusBar.Panels.Add;
  oPanel.Kind := spkIndicator;
  oPanel.IndicatorState := sisOff;
  oPanel.Text := 'Latency --';
  oPanel.AutoSize := True;
  oPanel := FStatusBar.Panels.Add;
  oPanel.Spring := True;
  // 3 (CS_STATUS_CLOCK): the UTC clock, from the frame tick
  oPanel := FStatusBar.Panels.Add;
  oPanel.Text := 'UTC --:--:--';
  oPanel.AutoSize := True;
  // 4: the version
  oPanel := FStatusBar.Panels.Add;
  oPanel.Text := DoVersionText;
  oPanel.AutoSize := True;
end;

procedure TsgcTraderMainForm.DoAddPanel(aPanel: TsgcTraderPanel;
  const aName: string; aKind: TsgcDockPanelKind; aPlacement: TsgcDockPlacement);
var
  oItem: TsgcDockPanel;
begin
  FPanels.Add(aPanel);
  aPanel.Hub := FHub;
  aPanel.OnNotify := OnPanelNotify;
  aPanel.Visible := False;
  aPanel.Parent := FDock;
  oItem := FDock.Panels.Add;
  oItem.Name := aName;
  oItem.Caption := aPanel.Title;
  oItem.Kind := aKind;
  oItem.Placement := aPlacement;
  // no view menu yet: Reset layout brings everything back, nothing closes
  oItem.Closable := False;
  oItem.Control := aPanel;
  FFrameTick.Add(aPanel);
end;

procedure TsgcTraderMainForm.DoBuildDock;
var
  oChart: TsgcTraderChartPanel;
  oChart2: TsgcTraderPanel;
  oBook: TsgcTraderOrderBookPanel;
begin
  FDock := TsgcVCLDockManager.Create(Self);
  FDock.Parent := Self;
  FDock.Align := alClient;
  FDock.DocumentShowNewButton := False;
  FDock.Panels.BeginUpdate;
  try
    // the frames are created without owner: their dfm names repeat. Every
    // panel but Chart 2 is on the default link group: a watchlist click
    // moves them all; Chart 2 keeps its own symbol
    // an order asked on a chart goes to the order entry of its link
    oChart := TsgcTraderChartPanel.Create(nil);
    oChart.OnOrderRequest := OnChartOrderRequest;
    DoAddPanel(DoLinked(oChart), CS_TRADER_PANEL_CHART, dpkDocument,
      dplDocument);
    oChart := TsgcTraderChartPanel.Create(nil);
    oChart.OnOrderRequest := OnChartOrderRequest;
    oChart2 := oChart;
    oChart2.Title := 'Chart 2';
    DoAddPanel(oChart2, CS_TRADER_PANEL_CHART2, dpkDocument, dplDocument);
    // a price picked on the book goes to the order entry of its link
    oBook := TsgcTraderOrderBookPanel.Create(nil);
    oBook.OnPricePicked := OnBookPricePicked;
    DoAddPanel(DoLinked(oBook), CS_TRADER_PANEL_ORDERBOOK, dpkTool, dplRight);
    DoAddPanel(DoLinked(TsgcTraderTradesPanel.Create(nil)),
      CS_TRADER_PANEL_TRADES, dpkTool, dplRight);
    DoAddPanel(DoLinked(TsgcTraderWatchlistPanel.Create(nil)),
      CS_TRADER_PANEL_WATCHLIST, dpkTool, dplLeft);
    DoAddPanel(DoLinked(TsgcTraderOrderEntryPanel.Create(nil)),
      CS_TRADER_PANEL_ORDERENTRY, dpkTool, dplRight);
    DoAddPanel(DoLinked(TsgcTraderAccountPanel.Create(nil)),
      CS_TRADER_PANEL_ACCOUNT, dpkTool, dplBottom);
  finally
    FDock.Panels.EndUpdate;
  end;
end;

function TsgcTraderMainForm.DoLinked(aPanel: TsgcTraderPanel): TsgcTraderPanel;
begin
  aPanel.LinkColor := CS_DEFAULT_LINK;
  Result := aPanel;
end;

function TsgcTraderMainForm.DoPanelNames: TArray<string>;
var
  i: Integer;
begin
  SetLength(Result, FDock.Panels.Count);
  for i := 0 to FDock.Panels.Count - 1 do
    Result[i] := FDock.Panels[i].Name;
end;

{ commands }

procedure TsgcTraderMainForm.DoAddPresetCommand(aPreset: TsgcTraderPreset);
var
  vName: string;
begin
  // a method of its own: every closure captures its own preset name
  vName := sgcTraderPresetName(aPreset);
  FCommands.Add(CS_TRADER_CMD_PRESET + vName, 'Workspace: ' + vName,
    'Workspace', 'Switch to the ' + vName + ' workspace',
    'Ctrl+' + IntToStr(Ord(aPreset) + 1), procedure
    begin
      DoOpenWorkspace(vName, True);
    end, function: Boolean
    begin
      Result := not SameText(FWorkspace, vName);
    end);
end;

procedure TsgcTraderMainForm.DoBuildCommands;
var
  vPreset: TsgcTraderPreset;
begin
  FCommands := TsgcTraderCommands.Create(Self);
  // the palette lists the instruments of the brokers (Symbols)
  FCommands.SymbolsProvider := procedure(const aQuery: string; aList: TStrings)
    begin
      DoFillSymbols(aQuery, aList);
    end;
  FCommands.OnSymbol := procedure(const aSymbol: string)
    begin
      DoPickSymbol(aSymbol);
    end;
  FCommands.Add(CS_TRADER_CMD_PALETTE, 'Command palette', 'General',
    'Search a symbol or a command', 'Ctrl+K', procedure
    begin
      DoShowPalette;
    end).InPalette := False;
  for vPreset := Low(TsgcTraderPreset) to High(TsgcTraderPreset) do
    DoAddPresetCommand(vPreset);
  FCommands.Add(CS_TRADER_CMD_SAVE_AS, 'Save workspace as...', 'Workspace',
    'Save the layout under a new name', 'Ctrl+Shift+S', procedure
    begin
      DoSaveWorkspaceAs;
    end);
  FCommands.Add(CS_TRADER_CMD_RESET, 'Reset layout', 'Workspace',
    'The workspace back to the layout of its preset', 'Ctrl+Shift+R', procedure
    begin
      DoResetLayout;
    end);
  FCommands.Add(CS_TRADER_CMD_THEME, 'Toggle dark or light theme', 'View',
    'Switch between the dark and the light theme', 'Ctrl+Shift+T', procedure
    begin
      DoApplyTheme(not FDark);
      DoSaveSettings;
    end);
  FCommands.Add(CS_TRADER_CMD_NOTIFICATIONS, 'Show notifications', 'View',
    'The inbox of fills, rejects and messages', 'Ctrl+Shift+N', procedure
    begin
      DoToggleInbox;
    end);
  FCommands.Add(CS_TRADER_CMD_SETTINGS, 'Settings...', 'General',
    'Theme, brokers, trading, risk and hotkeys', 'Ctrl+Shift+O', procedure
    begin
      DoOpenSettings;
    end);
  // the trading commands: no default shortcut (the Hotkeys page binds
  // them), enabled while the broker is live and trading is allowed
  FCommands.Add(CS_TRADER_CMD_BUY_ASK, 'Buy at ask', 'Trading',
    'Buy the order entry size with a limit at the best ask', '', procedure
    begin
      DoTradeAtBest(tsBuy);
    end, function: Boolean
    begin
      Result := DoCanTradeEntry;
    end);
  FCommands.Add(CS_TRADER_CMD_SELL_BID, 'Sell at bid', 'Trading',
    'Sell the order entry size with a limit at the best bid', '', procedure
    begin
      DoTradeAtBest(tsSell);
    end, function: Boolean
    begin
      Result := DoCanTradeEntry;
    end);
  FCommands.Add(CS_TRADER_CMD_CANCEL_ALL, 'Cancel all orders', 'Trading',
    'Cancel every open order of the active broker (asks first)', '', procedure
    begin
      DoCancelAllOrders;
    end, function: Boolean
    begin
      Result := (FHub <> nil) and sgcTraderTradingLive(FHub, FHub.ActiveBroker);
    end);
  FCommands.Add(CS_TRADER_CMD_FLATTEN, 'Flatten position', 'Trading',
    'Close the position of the symbol with a reduce only market order', '',
    procedure
    begin
      DoFlattenPosition;
    end, function: Boolean
    begin
      Result := DoCanTradeEntry;
    end);
  FCommands.Add(CS_TRADER_CMD_LOCK, 'Lock trading', 'Trading',
    'Cancel every order and block new orders (kill switch, asks first)',
    'Ctrl+Shift+L', procedure
    begin
      DoLockTrading;
    end, function: Boolean
    begin
      Result := (FHub <> nil) and (FHub.ActiveBroker <> '');
    end);
  sgcTraderAddUnlockCommand(FCommands, procedure
    begin
      DoUnlockTrading;
    end, function: Boolean
    begin
      Result := (FHub <> nil) and (FHub.ActiveBroker <> '');
    end);
  FCommands.LoadKeymap(FSettings);
end;

// the searchable list, built again when the instrument registry of a broker
// moved its version; the hub copies the symbols under the registry lock, so
// an unchanged registry costs one version compare per broker
procedure TsgcTraderMainForm.DoUpdateSymbolIndex(aRefresh: Boolean);
var
  vKeys, vSymbols: TArray<string>;
  vChanged: Boolean;
  i, j: Integer;
  vLink: TsgcTraderHubLink;
  vSymbol: string;
begin
  if FHub = nil then
    Exit;
  if FSymbolIndex = nil then
    FSymbolIndex := TsgcTraderSymbolIndex.Create;
  vKeys := FHub.BrokerKeys;
  vChanged := Length(vKeys) <> Length(FSymbolKeys);
  if vChanged then
  begin
    FSymbolKeys := vKeys;
    SetLength(FSymbolVersions, Length(vKeys));
    SetLength(FSymbolLists, Length(vKeys));
    for i := 0 to High(vKeys) do
    begin
      FSymbolVersions[i] := 0;
      FSymbolLists[i] := nil;
    end;
  end;
  for i := 0 to High(FSymbolKeys) do
    if FHub.TryReadInstrumentSymbols(FSymbolKeys[i], FSymbolVersions[i],
      vSymbols) then
    begin
      FSymbolLists[i] := vSymbols;
      vChanged := True;
      // the default link started on a default symbol before the venue listed
      // its instruments: one it holds
      vLink := FHub.GetLink(CS_DEFAULT_LINK);
      if SameText(vLink.BrokerKey, FSymbolKeys[i]) then
      begin
        vSymbol := sgcTraderVenueSymbol(vLink.Symbol, DoHasSpot(FSymbolKeys[i]),
          vSymbols);
        if vSymbol <> vLink.Symbol then
        begin
          sgcTraderLog.Info('App', '%s lists no %s, default symbol %s',
            [FSymbolKeys[i], vLink.Symbol, vSymbol]);
          FHub.SetLinkSymbol(CS_DEFAULT_LINK, FSymbolKeys[i], vSymbol);
        end;
      end;
    end;
  if not vChanged then
    Exit;
  FSymbolIndex.Clear;
  for i := 0 to High(FSymbolKeys) do
    for j := 0 to High(FSymbolLists[i]) do
      FSymbolIndex.Add(FSymbolKeys[i], FSymbolLists[i][j]);
  if FSymbolIndex.Count > 0 then
    sgcTraderLog.Info('Palette', '%d symbols of %d brokers',
      [FSymbolIndex.Count, Length(FSymbolKeys)]);
  // the results of the open palette show the new symbols
  if aRefresh and (FPalette <> nil) and FPalette.Visible then
    FPalette.Model.Refresh;
end;

// the rows of the watchlist file (the watchlist saves every change), read
// again when the file changed
procedure TsgcTraderMainForm.DoUpdateWatchItems;
var
  vFile, vSource: string;
  vAge: TDateTime;
  vItems: TsgcTraderWatchItems;
begin
  vFile := TPath.Combine(sgcTraderDataFolder, CS_TRADER_WATCH_FILE);
  if not FileAge(vFile, vAge) then
    vAge := 0;
  if (vAge = FWatchAge) and (FWatchItems <> nil) then
    Exit;
  FWatchAge := vAge;
  vItems := nil;
  try
    if (vAge = 0) or not sgcTraderWatchFromJSON(TFile.ReadAllText(vFile,
      TEncoding.UTF8), vItems, vSource) then
      vItems := sgcTraderWatchDefault(FHub.ActiveBroker);
  except
    vItems := sgcTraderWatchDefault(FHub.ActiveBroker);
  end;
  FWatchItems := vItems;
end;

procedure TsgcTraderMainForm.DoFillSymbols(const aQuery: string;
aList: TStrings);
var
  i: Integer;
begin
  if FHub = nil then
    Exit;
  if FSymbolIndex = nil then
    DoUpdateSymbolIndex(False);
  DoUpdateWatchItems;
  for i := 0 to FSymbolIndex.Match(aQuery, FWatchItems) - 1 do
    aList.Add(FSymbolIndex.PaletteLine(i));
end;

// a symbol of the palette does what a click on a watchlist row does: the
// panels of the default link follow it
procedure TsgcTraderMainForm.DoPickSymbol(const aText: string);
var
  vKey, vSymbol: string;
begin
  if (FHub <> nil) and sgcTraderSymbolPickParse(aText, vKey, vSymbol) then
    FHub.SetLinkSymbol(CS_DEFAULT_LINK, vKey, vSymbol);
end;

procedure TsgcTraderMainForm.DoBuildPalette;
begin
  FPalette := TsgcVCLCommandPalette.Create(Self);
  // no shortcut of its own: the keymap opens it (commandPalette)
  FPalette.ShortCut := 0;
  FPalette.Placeholder := 'Type a symbol or a command';
  // a command not available now shows greyed (the workspace shown)
  FPalette.ShowDisabled := True;
  FCommands.AttachPalette(FPalette);
end;

procedure TsgcTraderMainForm.DoBuildNotifications;
begin
  FNotifier := TsgcTraderNotifier.Create(Self);
  FNotifier.OnUnreadChange := OnUnreadChange;
end;

function TsgcTraderMainForm.DoHintWithKey(const aHint,
  aCommandId: string): string;
var
  oCommand: TsgcTraderCommand;
begin
  Result := aHint;
  oCommand := FCommands.Find(aCommandId);
  if (oCommand <> nil) and (oCommand.ShortCut <> 0) then
    Result := Result + ' (' + sgcTraderShortCutText(oCommand.ShortCut) + ')';
end;

procedure TsgcTraderMainForm.DoUpdateShortCutTexts;
var
  oCommand: TsgcTraderCommand;
begin
  oCommand := FCommands.Find(CS_TRADER_CMD_PALETTE);
  FSearchItem.Caption := 'Search';
  if oCommand.ShortCut <> 0 then
    FSearchItem.Caption := 'Search    ' + sgcTraderShortCutText
      (oCommand.ShortCut);
  FSearchItem.Hint := DoHintWithKey('Search a symbol or a command',
    CS_TRADER_CMD_PALETTE);
  FThemeItem.Hint := DoHintWithKey('Dark or light theme', CS_TRADER_CMD_THEME);
  FBellItem.Hint := DoHintWithKey('Notifications', CS_TRADER_CMD_NOTIFICATIONS);
  FSettingsItem.Hint := DoHintWithKey('Settings', CS_TRADER_CMD_SETTINGS);
end;

procedure TsgcTraderMainForm.DoShowPalette;
begin
  if FPalette.Visible then
  begin
    FPalette.Close;
    Exit;
  end;
  DoUpdateSymbolIndex(False);
  // the enabled state of every command is read again
  FPalette.Model.Refresh;
  FPalette.Show;
end;

procedure TsgcTraderMainForm.DoToggleInbox;
begin
  FNotifier.ToggleInbox(FToolbar.ClientToScreen(Point(FToolbar.ClientWidth - 8,
    FToolbar.Height)));
end;

procedure TsgcTraderMainForm.DoLockTrading;
var
  vKey, vTitle, vText: string;
  vConfirmed: Boolean;
  vResult: TsgcTraderHubResult;
  oDialog: TsgcVCLTaskDialog;
begin
  // the kill switch of the active broker, after the user said yes
  if FHub = nil then
    Exit;
  vKey := FHub.ActiveBroker;
  if sgcTraderLockStep(vKey, False, False) <> tlsAsk then
    Exit;
  oDialog := TsgcVCLTaskDialog.Create(nil);
  try
    oDialog.Caption := 'sgcTrader';
    oDialog.Title := 'Lock trading on ' + vKey + '?';
    oDialog.Text := 'The kill switch cancels every open order of this ' +
      'broker and blocks new orders until you unlock trading.';
    oDialog.Icon := dicWarning;
    oDialog.CommonButtons := [dcbYes, dcbNo];
    oDialog.DefaultButton := dcbYes;
    oDialog.CancelButton := dcbNo;
    vConfirmed := oDialog.Execute;
  finally
    oDialog.Free;
  end;
  if sgcTraderLockStep(vKey, True, vConfirmed) <> tlsLock then
    Exit;
  vResult := FHub.KillSwitch(vKey);
  if sgcTraderLockResultText(vKey, vResult, vTitle, vText) then
    FNotifier.Notify(tnkSuccess, vTitle, vText)
  else
    FNotifier.Notify(tnkWarning, vTitle, vText);
end;

procedure TsgcTraderMainForm.DoUnlockTrading;
var
  vKey: string;
  vResult: TsgcTraderHubResult;
  vStep: TsgcTraderUnlockStep;
  vConfirmed: Boolean;
  oDialog: TsgcVCLTaskDialog;
begin
  // the active broker: hrConfirm first, then again once the user said yes
  if FHub = nil then
    Exit;
  vKey := FHub.ActiveBroker;
  vConfirmed := False;
  vResult := FHub.UnlockTrading(vKey, vConfirmed);
  vStep := sgcTraderUnlockStep(vResult, vConfirmed);
  if vStep = tusConfirm then
  begin
    oDialog := TsgcVCLTaskDialog.Create(nil);
    try
      oDialog.Caption := 'sgcTrader';
      oDialog.Title := 'Unlock trading on ' + vKey + '?';
      oDialog.Text := 'New orders were blocked by the kill switch. ' +
        'Unlocking allows new orders on this broker again.';
      oDialog.Icon := dicWarning;
      oDialog.CommonButtons := [dcbYes, dcbNo];
      oDialog.DefaultButton := dcbNo;
      oDialog.CancelButton := dcbNo;
      if not oDialog.Execute then
        Exit;
    finally
      oDialog.Free;
    end;
    vConfirmed := True;
    vResult := FHub.UnlockTrading(vKey, vConfirmed);
    vStep := sgcTraderUnlockStep(vResult, vConfirmed);
  end;
  if vStep = tusUnlocked then
    FNotifier.Notify(tnkSuccess, 'Trading unlocked',
      vKey + ' accepts new orders again')
  else
    FNotifier.Notify(tnkWarning, 'Unlock trading',
      sgcTraderUnlockRefusalText(vResult));
end;

function TsgcTraderMainForm.DoTradeEntry: TsgcTraderPanel;
var
  i: Integer;
begin
  // the order entry of the active broker, else the first order entry
  Result := nil;
  for i := 0 to FPanels.Count - 1 do
    if FPanels[i] is TsgcTraderOrderEntryPanel then
    begin
      if Result = nil then
        Result := FPanels[i];
      if (FHub <> nil) and (TsgcTraderOrderEntryPanel(FPanels[i])
        .BrokerKey = FHub.ActiveBroker) then
        Exit(FPanels[i]);
    end;
end;

function TsgcTraderMainForm.DoCanTradeEntry: Boolean;
var
  oEntry: TsgcTraderPanel;
begin
  oEntry := DoTradeEntry;
  Result := (oEntry <> nil) and TsgcTraderOrderEntryPanel(oEntry).CanTrade;
end;

function TsgcTraderMainForm.DoConfirmTrade(const aTitle, aText: string)
  : Boolean;
var
  oDialog: TsgcVCLTaskDialog;
begin
  oDialog := TsgcVCLTaskDialog.Create(nil);
  try
    oDialog.Caption := 'sgcTrader';
    oDialog.Title := aTitle;
    oDialog.Text := aText;
    oDialog.Icon := dicWarning;
    oDialog.CommonButtons := [dcbYes, dcbNo];
    oDialog.DefaultButton := dcbNo;
    oDialog.CancelButton := dcbNo;
    Result := oDialog.Execute;
  finally
    oDialog.Free;
  end;
end;

procedure TsgcTraderMainForm.DoTradeAtBest(aSide: TsgcTraderSide);
var
  oEntry: TsgcTraderPanel;
  vTitle, vReason: string;
begin
  if aSide = tsBuy then
    vTitle := 'Buy at ask'
  else
    vTitle := 'Sell at bid';
  oEntry := DoTradeEntry;
  if oEntry = nil then
    vReason := 'Open an order entry panel first'
  else
    // the send path of the ticket: risk checks, confirmations and toasts
    vReason := TsgcTraderOrderEntryPanel(oEntry).SendAtBest(aSide);
  if vReason <> '' then
    FNotifier.Notify(tnkWarning, vTitle, vReason);
end;

procedure TsgcTraderMainForm.DoCancelAllOrders;
var
  vKey: string;
  vResult: TsgcTraderHubResult;
begin
  // the Cancel all of the open orders tab: every symbol of the active broker
  if FHub = nil then
    Exit;
  vKey := FHub.ActiveBroker;
  if (vKey = '') or not DoConfirmTrade('Cancel all orders?',
    'Every open order of every symbol on ' + vKey + ' is canceled.') then
    Exit;
  vResult := FHub.CancelAll(vKey, '');
  if vResult.Accepted then
    FNotifier.Notify(tnkSuccess, 'Cancel all orders', 'Every open order on ' +
      vKey + ' is being canceled')
  else
    FNotifier.Notify(tnkWarning, 'Cancel all orders refused', vResult.Reason);
end;

procedure TsgcTraderMainForm.DoFlattenPosition;
var
  oEntry: TsgcTraderPanel;
  vReason: string;
begin
  oEntry := DoTradeEntry;
  if oEntry = nil then
    vReason := 'Open an order entry panel first'
  else
    vReason := TsgcTraderOrderEntryPanel(oEntry).FlattenPosition;
  if vReason <> '' then
    FNotifier.Notify(tnkWarning, 'Flatten position', vReason);
end;

procedure TsgcTraderMainForm.DoOpenSettings;
begin
  if not TsgcTraderSettingsDialog.Execute(FSettings, FCommands, FCredentials)
  then
    Exit;
  FFrameTick.Hz := FSettings.GetInt(CS_TRADER_SET_FRAME_RATE, 30);
  DoApplyTheme(not SameText(FSettings.GetStr(CS_TRADER_SET_THEME, 'dark'),
    'light'));
  DoUpdateShortCutTexts;
  DoSaveSettings;
end;

procedure TsgcTraderMainForm.OnPanelNotify(Sender: TObject;
aKind: TsgcTraderNotifyKind; const aTitle, aText: string);
begin
  // a panel notice: the same toast and inbox as the main window notices
  if FNotifier <> nil then
    FNotifier.Notify(aKind, aTitle, aText);
end;

procedure TsgcTraderMainForm.OnUnreadChange(Sender: TObject);
var
  vCount: Integer;
begin
  vCount := FNotifier.UnreadCount;
  if vCount <= 0 then
    FBellItem.Badge := ''
  else if vCount > 99 then
    FBellItem.Badge := '99+'
  else
    FBellItem.Badge := IntToStr(vCount);
end;

{ theme }

function TsgcTraderMainForm.DoAccentColor(aDark: Boolean): TsgcUIColor;
var
  vText: string;
  vValue: Integer;
begin
  // ui.accent "#RRGGBB", else the Windows accent (0: the preset accent)
  vText := Trim(FSettings.GetStr(CS_TRADER_SET_ACCENT, ''));
  if (Length(vText) = 7) and (vText[1] = '#') and
    TryStrToInt('$' + Copy(vText, 2, 6), vValue) then
    Result := $FF000000 or Cardinal(vValue)
  else
    Result := sgcUISystemAccentColor(aDark);
end;

procedure TsgcTraderMainForm.DoApplyTheme(aDark: Boolean);
var
  i: Integer;
  vTheme: TsgcUITheme;
begin
  FDark := aDark;
  if FDark then
    vTheme := utDark
  else
    vTheme := utLight;
  sgcUISetApplicationAccentColor(DoAccentColor(FDark));
  // the Fluent preset makes sgcUIApplyThemeToForm also set the dark window
  // frame (title bar) of the form
  sgcUISetApplicationTheme(vTheme, True);
  sgcUIApplyThemeToForm(Self, vTheme);
  Color := sgcUIColorToVCL(sgcUIThemeDef(vTheme).Background);
  for i := 0 to FPanels.Count - 1 do
    FPanels[i].ApplyTheme(vTheme);
  if FPalette <> nil then
    FPalette.Theme := vTheme;
  if FNotifier <> nil then
    FNotifier.ApplyTheme(vTheme);
  FThemeItem.Down := FDark;
  // the badge colour of the broker selector follows the theme
  DoUpdateBrokerItem;
end;

{ workspaces }

procedure TsgcTraderMainForm.DoApplyPreset(aPreset: TsgcTraderPreset);
begin
  FPreset := aPreset;
  FDock.LoadLayout(sgcTraderPresetLayout(aPreset));
end;

procedure TsgcTraderMainForm.DoOpenWorkspace(const aName: string;
aReadSaved: Boolean);
var
  vText, vFile: string;
  vPreset: TsgcTraderPreset;
  vLoaded: Boolean;
begin
  // the workspace left keeps its changes
  if FWorkspace <> '' then
    DoSaveWorkspace;
  FWorkspace := aName;
  // the preset a workspace starts from and Reset layout returns to
  if not sgcTraderPresetByName(aName, vPreset) then
    if not sgcTraderPresetByName(FSettings.GetStr(CS_SET_WORKSPACES + aName +
      '.preset', ''), vPreset) then
      vPreset := tpClassic;
  vLoaded := False;
  if aReadSaved then
  begin
    vFile := sgcTraderWorkspaceFile(aName);
    if FileExists(vFile) then
      try
        vText := TFile.ReadAllText(vFile, TEncoding.UTF8);
        // a file without every panel is from another version: the preset
        vLoaded := sgcTraderLayoutHasPanels(vText, DoPanelNames) and
          FDock.LoadLayout(vText);
      except
        // corrupt or unreadable: the preset, silently
        vLoaded := False;
      end;
  end;
  if vLoaded then
    FPreset := vPreset
  else
    DoApplyPreset(vPreset);
  FWorkspaceItem.Caption := 'Workspace: ' + FWorkspace;
end;

procedure TsgcTraderMainForm.DoSaveWorkspace;
begin
  if (FShotsFolder <> '') or (FWorkspace = '') then
    Exit;
  try
    ForceDirectories(sgcTraderWorkspaceFolder);
    FDock.SaveLayoutToFile(sgcTraderWorkspaceFile(FWorkspace));
  except
    // a layout is a convenience: never fail the caller
  end;
end;

procedure TsgcTraderMainForm.DoSaveWorkspaceAs;
var
  vName: string;
  vPreset: TsgcTraderPreset;
begin
  vName := FWorkspace;
  if not InputQuery('Save workspace', 'Workspace name', vName) then
    Exit;
  vName := Trim(vName);
  if not sgcTraderValidWorkspaceName(vName) then
  begin
    MessageDlg('A workspace name has 1 to 40 letters, digits, spaces, ' +
      'hyphens or underscores.', mtWarning, [mbOK], 0);
    Exit;
  end;
  if not sgcTraderPresetByName(vName, vPreset) then
    FSettings.SetStr(CS_SET_WORKSPACES + vName + '.preset',
      sgcTraderPresetName(FPreset));
  FWorkspace := vName;
  DoSaveWorkspace;
  FWorkspaceItem.Caption := 'Workspace: ' + FWorkspace;
  DoSaveSettings;
end;

procedure TsgcTraderMainForm.DoResetLayout;
begin
  DoApplyPreset(FPreset);
  DoSaveWorkspace;
end;

procedure TsgcTraderMainForm.OnWorkspaceMenuPopup(Sender: TObject);
var
  vPreset: TsgcTraderPreset;
  vName: string;
  oItem: TMenuItem;
  vSaved: TArray<string>;
begin
  FWorkspaceMenu.Items.Clear;
  for vPreset := Low(TsgcTraderPreset) to High(TsgcTraderPreset) do
  begin
    oItem := TMenuItem.Create(FWorkspaceMenu);
    oItem.Caption := sgcTraderPresetName(vPreset);
    oItem.Hint := oItem.Caption;
    oItem.Tag := CS_MENU_PRESET;
    oItem.RadioItem := True;
    oItem.Checked := SameText(FWorkspace, oItem.Caption);
    oItem.OnClick := OnWorkspaceMenuClick;
    FWorkspaceMenu.Items.Add(oItem);
  end;
  vSaved := sgcTraderSavedWorkspaces;
  if Length(vSaved) > 0 then
    FWorkspaceMenu.Items.Add(NewLine);
  for vName in vSaved do
  begin
    oItem := TMenuItem.Create(FWorkspaceMenu);
    oItem.Caption := vName;
    oItem.Hint := vName;
    oItem.Tag := CS_MENU_SAVED;
    oItem.RadioItem := True;
    oItem.Checked := SameText(FWorkspace, vName);
    oItem.OnClick := OnWorkspaceMenuClick;
    FWorkspaceMenu.Items.Add(oItem);
  end;
  FWorkspaceMenu.Items.Add(NewLine);
  oItem := TMenuItem.Create(FWorkspaceMenu);
  oItem.Caption := 'Save workspace as...';
  oItem.Tag := CS_MENU_SAVE_AS;
  oItem.OnClick := OnWorkspaceMenuClick;
  FWorkspaceMenu.Items.Add(oItem);
  oItem := TMenuItem.Create(FWorkspaceMenu);
  oItem.Caption := 'Reset layout';
  oItem.Tag := CS_MENU_RESET;
  oItem.OnClick := OnWorkspaceMenuClick;
  FWorkspaceMenu.Items.Add(oItem);
end;

procedure TsgcTraderMainForm.OnWorkspaceMenuClick(Sender: TObject);
var
  oItem: TMenuItem;
begin
  oItem := Sender as TMenuItem;
  case oItem.Tag of
    CS_MENU_PRESET, CS_MENU_SAVED:
      if not SameText(oItem.Hint, FWorkspace) then
        DoOpenWorkspace(oItem.Hint, True);
    CS_MENU_SAVE_AS:
      FCommands.Execute(CS_TRADER_CMD_SAVE_AS);
    CS_MENU_RESET:
      FCommands.Execute(CS_TRADER_CMD_RESET);
  end;
end;

procedure TsgcTraderMainForm.OnToolbarItemClick(Sender: TObject;
aItem: TsgcToolbarItem);
begin
  case aItem.Tag of
    CS_CMD_SEARCH:
      FCommands.Execute(CS_TRADER_CMD_PALETTE);
    CS_CMD_THEME:
      begin
        DoApplyTheme(aItem.Down);
        DoSaveSettings;
      end;
    CS_CMD_BELL:
      FCommands.Execute(CS_TRADER_CMD_NOTIFICATIONS);
    CS_CMD_SETTINGS:
      FCommands.Execute(CS_TRADER_CMD_SETTINGS);
  end;
end;

{ settings and window placement }

procedure TsgcTraderMainForm.DoDefaultPlacement;
var
  vArea: TRect;
  vWidth, vHeight: Integer;
begin
  vArea := Screen.WorkAreaRect;
  vWidth := vArea.Width * 9 div 10;
  if vWidth > 1600 then
    vWidth := 1600;
  vHeight := vArea.Height * 9 div 10;
  if vHeight > 960 then
    vHeight := 960;
  Position := poDesigned;
  SetBounds(vArea.Left + (vArea.Width - vWidth) div 2,
    vArea.Top + (vArea.Height - vHeight) div 2, vWidth, vHeight);
end;

procedure TsgcTraderMainForm.DoLoadPlacement;
var
  vRect: TRect;
  vLeft, vTop, vWidth, vHeight: Integer;
begin
  vLeft := FSettings.GetInt(CS_SET_WINDOW + 'left', 0);
  vTop := FSettings.GetInt(CS_SET_WINDOW + 'top', 0);
  vWidth := FSettings.GetInt(CS_SET_WINDOW + 'width', 0);
  vHeight := FSettings.GetInt(CS_SET_WINDOW + 'height', 0);
  vRect := Rect(vLeft, vTop, vLeft + vWidth, vTop + vHeight);
  // none saved, too small or off every monitor (one unplugged): the default
  if (vWidth < 480) or (vHeight < 320) or
    (Screen.MonitorFromRect(vRect, mdNull) = nil) then
  begin
    DoDefaultPlacement;
    Exit;
  end;
  Position := poDesigned;
  BoundsRect := vRect;
  if FSettings.GetBool(CS_SET_WINDOW + 'maximized', False) then
    WindowState := wsMaximized;
end;

procedure TsgcTraderMainForm.DoSavePlacement;
var
  vPlacement: TWindowPlacement;
  vRect: TRect;
  oMonitor: TMonitor;
begin
  FillChar(vPlacement, SizeOf(vPlacement), 0);
  vPlacement.Length := SizeOf(vPlacement);
  if not HandleAllocated or not GetWindowPlacement(Handle, @vPlacement) then
    Exit;
  // the restored bounds, from workspace to screen coordinates
  vRect := vPlacement.rcNormalPosition;
  OffsetRect(vRect, Screen.WorkAreaLeft, Screen.WorkAreaTop);
  FSettings.SetInt(CS_SET_WINDOW + 'left', vRect.Left);
  FSettings.SetInt(CS_SET_WINDOW + 'top', vRect.Top);
  FSettings.SetInt(CS_SET_WINDOW + 'width', vRect.Width);
  FSettings.SetInt(CS_SET_WINDOW + 'height', vRect.Height);
  FSettings.SetBool(CS_SET_WINDOW + 'maximized', IsZoomed(Handle));
  oMonitor := Screen.MonitorFromWindow(Handle, mdNearest);
  if oMonitor <> nil then
    FSettings.SetInt(CS_SET_WINDOW + 'monitor', oMonitor.MonitorNum);
end;

procedure TsgcTraderMainForm.DoSaveSettings;
begin
  if FShotsFolder <> '' then
    Exit;
  try
    FSettings.SetStr(CS_TRADER_SET_THEME, IfThen(FDark, 'dark', 'light'));
    FSettings.SetInt(CS_TRADER_SET_FRAME_RATE, FFrameTick.Hz);
    if FWorkspace <> '' then
      FSettings.SetStr(CS_SET_WORKSPACE, FWorkspace);
    DoSavePlacement;
    FSettings.Save;
  except
    // a read only profile must not stop the application
  end;
end;

function TsgcTraderMainForm.DoVersionText: string;
var
  vSize, vHandle: DWORD;
  vLen: UINT;
  vBuffer: TBytes;
  vInfo: PVSFixedFileInfo;
begin
  Result := 'sgcTrader';
  vSize := GetFileVersionInfoSize(PChar(ParamStr(0)), vHandle);
  if vSize = 0 then
    Exit;
  SetLength(vBuffer, vSize);
  if GetFileVersionInfo(PChar(ParamStr(0)), 0, vSize, @vBuffer[0]) and
    VerQueryValue(@vBuffer[0], '\', Pointer(vInfo), vLen) and
    (vInfo.dwFileVersionMS <> 0) then
    Result := Format('sgcTrader %d.%d.%d', [HiWord(vInfo.dwFileVersionMS),
      LoWord(vInfo.dwFileVersionMS), HiWord(vInfo.dwFileVersionLS)]);
end;

{ frame tick }

procedure TsgcTraderMainForm.DoDrainHub;
const
  CS_KINDS: array [TsgcTraderHubNoticeKind] of TsgcTraderNotifyKind =
    (tnkSuccess, tnkError, tnkWarning, tnkWarning, tnkWarning,
    tnkError, tnkInfo);
var
  vNotices: TArray<TsgcTraderHubNotice>;
  i, vCount: Integer;
begin
  // the toasts of the hub notifications, a few per frame
  if FHub = nil then
    Exit;
  vCount := FHub.DrainNotices(vNotices, 20);
  for i := 0 to vCount - 1 do
    FNotifier.Notify(CS_KINDS[vNotices[i].Kind], vNotices[i].Title,
      vNotices[i].Text);
end;

function TsgcTraderMainForm.DoStatusIndex(const aKey: string): Integer;
var
  i: Integer;
begin
  for i := 0 to High(FStatusKeys) do
    if SameText(FStatusKeys[i], aKey) then
      Exit(i);
  Result := -1;
end;

function TsgcTraderMainForm.DoStatusLight(const aStatus: TsgcTraderHubStatus)
  : TsgcStatusIndicatorState;
begin
  if aStatus.State = tssLive then
  begin
    if aStatus.MarketDataLive then
      Result := sisOk
    else
      Result := sisWarning;
  end
  else if aStatus.State <> tssStopped then
    Result := sisWarning
  else if aStatus.BlockReason <> '' then
    Result := sisError
  else
    Result := sisOff;
end;

function TsgcTraderMainForm.DoLightColor(aLight: TsgcStatusIndicatorState)
  : TsgcUIColor;
begin
  case aLight of
    sisOk:
      if FDark then
        Result := CS_STATUSBAR_OK_DARK
      else
        Result := CS_STATUSBAR_OK_LIGHT;
    sisWarning:
      if FDark then
        Result := CS_STATUSBAR_WARNING_DARK
      else
        Result := CS_STATUSBAR_WARNING_LIGHT;
    sisError:
      if FDark then
        Result := CS_STATUSBAR_ERROR_DARK
      else
        Result := CS_STATUSBAR_ERROR_LIGHT;
  else
    Result := TsgcUIColor($FF8B949E);
  end;
end;

procedure TsgcTraderMainForm.DoUpdateBrokerItem;
var
  i: Integer;
  vKey: string;
begin
  // the selector shows the active broker and its state as a coloured badge
  if (FBrokerItem = nil) or (FHub = nil) then
    Exit;
  vKey := FHub.ActiveBroker;
  i := DoStatusIndex(vKey);
  if i < 0 then
  begin
    FBrokerItem.Caption := 'No broker';
    FBrokerItem.Badge := '';
    Exit;
  end;
  FBrokerItem.Caption := vKey;
  FBrokerItem.Badge := CS_BROKER_STATE_NAMES[FStatus[i].State];
  FBrokerItem.BadgeColor := DoLightColor(DoStatusLight(FStatus[i]));
end;

function TsgcTraderMainForm.DoHasSpot(const aKey: string): Boolean;
begin
  Result := sgcTraderHasSpot(FHub.Capabilities(aKey));
end;

function TsgcTraderMainForm.DoKnownSymbols(const aKey: string): TArray<string>;
var
  vVersion: Int64;
begin
  vVersion := 0;
  if (FHub = nil) or not FHub.TryReadInstrumentSymbols(aKey, vVersion, Result)
  then
    Result := nil;
end;

function TsgcTraderMainForm.DoChartFocused: Boolean;
var
  oControl: TWinControl;
begin
  Result := False;
  oControl := Screen.ActiveControl;
  while oControl <> nil do
  begin
    if oControl is TsgcTraderChartPanel then
      Exit(True);
    oControl := oControl.Parent;
  end;
end;

procedure TsgcTraderMainForm.OnBookPricePicked(Sender: TObject;
const aPrice: TsgcTraderDecimal; aSide: TsgcTraderOBSide);
var
  oBook: TsgcTraderOrderBookPanel;
  oEntry: TsgcTraderOrderEntryPanel;
  i: Integer;
begin
  if not(Sender is TsgcTraderOrderBookPanel) then
    Exit;
  oBook := TsgcTraderOrderBookPanel(Sender);
  for i := 0 to FPanels.Count - 1 do
    if FPanels[i] is TsgcTraderOrderEntryPanel then
    begin
      oEntry := TsgcTraderOrderEntryPanel(FPanels[i]);
      if sgcTraderPricePickRoutes(oBook.LinkColor, oBook.BrokerKey,
        oBook.Symbol, oEntry.LinkColor, oEntry.BrokerKey, oEntry.Symbol) then
        oEntry.PickPrice(aPrice);
    end;
end;

procedure TsgcTraderMainForm.OnChartOrderRequest(Sender: TObject;
aSide: TsgcTraderSide; aOrderType: TsgcTraderOrderType;
const aPrice: TsgcTraderDecimal);
var
  oChart: TsgcTraderChartPanel;
  oEntry, oTarget: TsgcTraderOrderEntryPanel;
  vAction: TsgcTraderChartRequestAction;
  i: Integer;
begin
  // the chart never sends an order: the order entry of its link does, with
  // its preview, risk checks and confirmations
  if not(Sender is TsgcTraderChartPanel) then
    Exit;
  oChart := TsgcTraderChartPanel(Sender);
  oTarget := nil;
  for i := 0 to FPanels.Count - 1 do
    if FPanels[i] is TsgcTraderOrderEntryPanel then
    begin
      oEntry := TsgcTraderOrderEntryPanel(FPanels[i]);
      if sgcTraderPricePickRoutes(oChart.LinkColor, oChart.BrokerKey,
        oChart.Symbol, oEntry.LinkColor, oEntry.BrokerKey, oEntry.Symbol) then
      begin
        oTarget := oEntry;
        Break;
      end;
    end;
  vAction := sgcTraderChartRequestAction(oTarget <> nil,
    FSettings.GetBool(CS_TRADER_SET_CHART_ONE_CLICK, False));
  if vAction = tcaNoEntry then
    FNotifier.Notify(tnkInfo, 'Chart order',
      'Open an order entry linked to this chart')
  else if not oTarget.PrefillOrder(aSide, aOrderType, aPrice) then
    FNotifier.Notify(tnkWarning, 'Chart order',
      'The order entry cannot take this order yet')
  else if vAction = tcaSubmit then
    // chart one click trading: the normal submit path, hub confirms apply
    oTarget.Submit(aSide);
end;

procedure TsgcTraderMainForm.DoSetActiveBroker(const aKey: string);
var
  vSymbol: string;
begin
  FHub.SetActiveBroker(aKey);
  // the default link group follows the selector and keeps its symbol
  vSymbol := FHub.GetLink(CS_DEFAULT_LINK).Symbol;
  if vSymbol = '' then
    vSymbol := sgcTraderDefaultSymbol(DoHasSpot(FHub.ActiveBroker));
  FHub.SetLinkSymbol(CS_DEFAULT_LINK, FHub.ActiveBroker, vSymbol);
  sgcTraderLog.Info('App', 'active broker %s', [FHub.ActiveBroker]);
  DoUpdateBrokerItem;
end;

procedure TsgcTraderMainForm.OnBrokerMenuPopup(Sender: TObject);
var
  i: Integer;
  vActive: string;
  oItem: TMenuItem;
begin
  FBrokerMenu.Items.Clear;
  vActive := FHub.ActiveBroker;
  for i := 0 to High(FStatusKeys) do
  begin
    oItem := TMenuItem.Create(FBrokerMenu);
    oItem.Caption := FStatusKeys[i] + '    ' + CS_BROKER_STATE_NAMES
      [FStatus[i].State];
    oItem.Hint := FStatusKeys[i];
    oItem.Tag := i;
    oItem.RadioItem := True;
    oItem.Checked := SameText(FStatusKeys[i], vActive);
    // the state dot
    oItem.Bitmap.SetSize(12, 12);
    oItem.Bitmap.Canvas.Brush.Color := clFuchsia;
    oItem.Bitmap.Canvas.FillRect(Rect(0, 0, 12, 12));
    oItem.Bitmap.Canvas.Brush.Color :=
      sgcUIColorToVCL(DoLightColor(DoStatusLight(FStatus[i])));
    oItem.Bitmap.Canvas.Pen.Color := oItem.Bitmap.Canvas.Brush.Color;
    oItem.Bitmap.Canvas.Ellipse(2, 2, 10, 10);
    oItem.Bitmap.TransparentColor := clFuchsia;
    oItem.Bitmap.Transparent := True;
    oItem.OnClick := OnBrokerMenuClick;
    FBrokerMenu.Items.Add(oItem);
  end;
end;

procedure TsgcTraderMainForm.OnBrokerMenuClick(Sender: TObject);
var
  i: Integer;
begin
  i := TMenuItem(Sender).Tag;
  if (i >= 0) and (i <= High(FStatusKeys)) then
    DoSetActiveBroker(FStatusKeys[i]);
end;

procedure TsgcTraderMainForm.DoUpdateBrokerStatus;
var
  i, vIndex: Integer;
  vChanged: Boolean;
  vText, vLatency: string;
  vState, vOne, vLatencyLight: TsgcStatusIndicatorState;
  vMs: Int64;
begin
  // the broker lights: read once per frame, redrawn only when a status moved
  if FHub = nil then
    Exit;
  vChanged := False;
  for i := 0 to High(FStatusKeys) do
    if FHub.TryReadStatus(FStatusKeys[i], FStatusVersions[i], FStatus[i]) then
      vChanged := True;
  if not vChanged then
    Exit;
  vText := '';
  vState := sisOff;
  for i := 0 to High(FStatusKeys) do
  begin
    if vText <> '' then
      vText := vText + ', ';
    vText := vText + FStatusKeys[i] + ': ' + CS_BROKER_STATE_NAMES
      [FStatus[i].State];
    if FStatus[i].State = tssLive then
    begin
      if not FStatus[i].MarketDataLive then
        vText := vText + ' (no market data)';
    end
    else if FStatus[i].BlockReason <> '' then
      vText := vText + ' (' + FStatus[i].BlockReason + ')';
    vOne := DoStatusLight(FStatus[i]);
    // the kill switch (or risk.tradingLocked): new orders are blocked until
    // the Unlock trading command
    if FStatus[i].TradingLocked then
    begin
      vText := vText + ' (Trading locked)';
      if Ord(vOne) < Ord(sisWarning) then
        vOne := sisWarning;
    end;
    if Ord(vOne) > Ord(vState) then
      vState := vOne;
  end;
  // the latency of the active broker, else of the first live one with a
  // sample: green below CS_LATENCY_OK_MS, amber below CS_LATENCY_WARN_MS
  vIndex := DoStatusIndex(FHub.ActiveBroker);
  if (vIndex < 0) or (FStatus[vIndex].State <> tssLive) or
    (FStatus[vIndex].LatencyMs <= 0) then
  begin
    vIndex := -1;
    for i := 0 to High(FStatusKeys) do
      if (FStatus[i].State = tssLive) and (FStatus[i].LatencyMs > 0) then
      begin
        vIndex := i;
        Break;
      end;
  end;
  vLatency := 'Latency --';
  vLatencyLight := sisOff;
  if vIndex >= 0 then
  begin
    vMs := Round(FStatus[vIndex].LatencyMs);
    vLatency := 'Latency ' + IntToStr(vMs) + ' ms';
    if vMs < CS_LATENCY_OK_MS then
      vLatencyLight := sisOk
    else if vMs < CS_LATENCY_WARN_MS then
      vLatencyLight := sisWarning
    else
      vLatencyLight := sisError;
  end;
  FStatusBar.Panels[0].IndicatorState := vState;
  FStatusBar.SetPanelText(0, vText);
  FStatusBar.Panels[CS_STATUS_LATENCY].IndicatorState := vLatencyLight;
  FStatusBar.SetPanelText(CS_STATUS_LATENCY, vLatency);
  DoUpdateBrokerItem;
end;

procedure TsgcTraderMainForm.OnFrameTick(Sender: TObject; aNowMs: Int64);
var
  vTime: TSystemTime;
  vSecond: Integer;
begin
  DoDrainHub;
  DoUpdateBrokerStatus;
  // the instrument registries once per second: the open palette follows
  // them, the default link moves to a symbol the venue holds
  if aNowMs - FSymbolPollMs >= CS_SYMBOL_POLL_MS then
  begin
    FSymbolPollMs := aNowMs;
    DoUpdateSymbolIndex(True);
  end;
  GetSystemTime(vTime);
  vSecond := vTime.wHour * 3600 + vTime.wMinute * 60 + vTime.wSecond;
  if vSecond = FLastSecond then
    Exit;
  FLastSecond := vSecond;
  FStatusBar.SetPanelText(CS_STATUS_CLOCK, Format('UTC %.2d:%.2d:%.2d',
    [vTime.wHour, vTime.wMinute, vTime.wSecond]));
end;

procedure TsgcTraderMainForm.OnAppException(Sender: TObject; E: Exception);
var
  vAddress, vKey: string;
  vNow: Int64;
begin
  vAddress := '0x' + IntToHex(NativeUInt(ExceptAddr), SizeOf(Pointer) * 2);
  // an exception repeated by every frame is reported once, then counted
  vKey := E.ClassName + #1 + E.Message + #1 + vAddress;
  vNow := Int64(GetTickCount64);
  if (vKey = FLastError) and (vNow - FLastErrorMs < CS_ERROR_REPEAT_MS) then
  begin
    Inc(FErrorRepeats);
    Exit;
  end;
  if FErrorRepeats > 0 then
    sgcTraderLog.Error('App', 'the previous exception repeated %d times',
      [FErrorRepeats]);
  FLastError := vKey;
  FLastErrorMs := vNow;
  FErrorRepeats := 0;
  if FCrash <> nil then
    FCrash.HandleException(E, 'UI thread, raised at ' + vAddress)
  else
    sgcTraderReportException(E, 'UI thread, raised at ' + vAddress);
end;

{ screenshots (/shots) }

procedure TsgcTraderMainForm.DoPump(aMs: Integer);
var
  vEnd: UInt64;
  vNone: THandle;
begin
  vNone := 0;
  vEnd := GetTickCount64 + UInt64(aMs);
  repeat
    Application.ProcessMessages;
    // wakes on the next message, as an idle message loop does
    MsgWaitForMultipleObjects(0, vNone, False, 5, QS_ALLINPUT);
  until GetTickCount64 >= vEnd;
end;

procedure TsgcTraderMainForm.DoDrawWindows(aBitmap: TBitmap;
const aOrigin: TPoint);
var
  vWnd: HWND;
  vPid: DWORD;
  vList: TList<HWND>;
  vRect, vFrame: TRect;
  vOffset: TPoint;
  oPart: TBitmap;
  oControl: TWinControl;
begin
  // the windows of this process above the main window (palette, toasts,
  // inbox, dialogs), the lowest first; aOrigin is the screen point of the
  // pixel 0,0 of aBitmap
  vList := TList<HWND>.Create;
  try
    vWnd := GetWindow(Handle, GW_HWNDPREV);
    while vWnd <> 0 do
    begin
      vPid := 0;
      GetWindowThreadProcessId(vWnd, @vPid);
      if IsWindowVisible(vWnd) and (vPid = GetCurrentProcessId) then
        vList.Add(vWnd);
      vWnd := GetWindow(vWnd, GW_HWNDPREV);
    end;
    for vWnd in vList do
    begin
      GetWindowRect(vWnd, vRect);
      if DwmGetWindowAttribute(vWnd, DWMWA_EXTENDED_FRAME_BOUNDS, @vFrame,
        SizeOf(vFrame)) <> S_OK then
        vFrame := vRect;
      if (vFrame.Width <= 0) or (vFrame.Height <= 0) then
        Continue;
      oPart := TBitmap.Create;
      try
        oPart.PixelFormat := pf24bit;
        oPart.SetSize(vRect.Width, vRect.Height);
        if not DoPrintWindow(vWnd, oPart.Canvas.Handle, CS_PW_RENDERFULLCONTENT)
          or DoIsBlank(oPart) then
        begin
          oControl := FindControl(vWnd);
          if oControl = nil then
            Continue;
          vOffset := oControl.ClientToScreen(Point(0, 0));
          oControl.PaintTo(oPart.Canvas, vOffset.X - vRect.Left,
            vOffset.Y - vRect.Top);
          // the client area only: the frame is not painted
          vFrame := Rect(vOffset.X, vOffset.Y, vOffset.X + oControl.ClientWidth,
            vOffset.Y + oControl.ClientHeight);
        end;
        BitBlt(aBitmap.Canvas.Handle, vFrame.Left - aOrigin.X,
          vFrame.Top - aOrigin.Y, vFrame.Width, vFrame.Height,
          oPart.Canvas.Handle, vFrame.Left - vRect.Left,
          vFrame.Top - vRect.Top, SRCCOPY);
      finally
        oPart.Free;
      end;
    end;
  finally
    vList.Free;
  end;
end;

procedure TsgcTraderMainForm.DoSaveShot(const aFileName: string);
var
  vWindow, vFrame: TRect;
  oFull, oCrop: TBitmap;
  oPng: TPngImage;
begin
  GetWindowRect(Handle, vWindow);
  // the visible frame, without the invisible resize borders
  if DwmGetWindowAttribute(Handle, DWMWA_EXTENDED_FRAME_BOUNDS, @vFrame,
    SizeOf(vFrame)) <> S_OK then
    vFrame := vWindow;
  oFull := TBitmap.Create;
  oCrop := TBitmap.Create;
  oPng := TPngImage.Create;
  try
    oFull.PixelFormat := pf24bit;
    oFull.SetSize(vWindow.Width, vWindow.Height);
    oCrop.PixelFormat := pf24bit;
    if DoPrintWindow(Handle, oFull.Canvas.Handle, CS_PW_RENDERFULLCONTENT) and
      not DoIsBlank(oFull) then
    begin
      DoDrawWindows(oFull, vWindow.TopLeft);
      oCrop.SetSize(vFrame.Width, vFrame.Height);
      BitBlt(oCrop.Canvas.Handle, 0, 0, vFrame.Width, vFrame.Height,
        oFull.Canvas.Handle, vFrame.Left - vWindow.Left,
        vFrame.Top - vWindow.Top, SRCCOPY);
    end
    else
    begin
      // nothing composed (a disconnected session): the client area as the
      // controls paint it
      oCrop.SetSize(ClientWidth, ClientHeight);
      PaintTo(oCrop.Canvas, 0, 0);
      DoDrawWindows(oCrop, ClientToScreen(Point(0, 0)));
    end;
    oPng.Assign(oCrop);
    oPng.SaveToFile(aFileName);
  finally
    oPng.Free;
    oCrop.Free;
    oFull.Free;
  end;
end;

function TsgcTraderMainForm.DoShotName(const aWhat, aTheme: string): string;
begin
  Result := TPath.Combine(FShotsFolder, Format('%s_%s_1366x768.png',
    [aWhat, aTheme]));
end;

procedure TsgcTraderMainForm.DoRunUIShots;
var
  j: Integer;
  vTheme: string;
  vPage: TsgcTraderSettingsPage;
  vProfile: TsgcTraderBrokerProfile;
  vSecret: TsgcTraderApiSecret;
  oDialog: TsgcTraderSettingsDialog;
begin
  SetBounds(Screen.WorkAreaLeft, Screen.WorkAreaTop, 1366, 768);
  DoApplyPreset(tpClassic);
  FWorkspaceItem.Caption := 'Workspace: ' + sgcTraderPresetName(tpClassic);
  for j := 0 to 1 do
  begin
    vTheme := IfThen(j = 0, 'dark', 'light');
    DoApplyTheme(j = 0);
    DoPump(400);
    // the command palette with a query
    DoShowPalette;
    FPalette.Popup.Edit.Text := 'work';
    DoPump(400);
    DoSaveShot(DoShotName('palette', vTheme));
    FPalette.Close;
    // the toasts, then the inbox with the unread count on the bell
    FNotifier.Notify(tnkSuccess, 'Order filled',
      'Bought 0.0100 BTCUSDT at 64250.00 (sample)');
    FNotifier.Notify(tnkError, 'Order rejected',
      'Insufficient balance for 2.5000 ETHUSDT (sample)');
    FNotifier.Notify(tnkInfo, 'Workspace saved',
      'Pro (sample, no toast)', False);
    DoPump(900);
    DoSaveShot(DoShotName('toast', vTheme));
    FNotifier.Toast.CloseAll;
    DoPump(400);
    DoToggleInbox;
    DoPump(400);
    DoSaveShot(DoShotName('inbox', vTheme));
    FNotifier.HideInbox;
    FNotifier.Model.Clear;
    // every settings page, a sample profile on the Brokers page that is
    // never stored (no OK)
    oDialog := TsgcTraderSettingsDialog.CreateDialog(Self, FSettings, FCommands,
      FCredentials);
    try
      vProfile.Broker := 'binance';
      vProfile.Profile := 'main';
      vProfile.Testnet := True;
      vSecret.ApiKey := 'SAMPLEKEY0123456789ABCDEF';
      vSecret.ApiSecret := 'SAMPLESECRET0123456789';
      vSecret.Passphrase := '';
      oDialog.StoreProfile(-1, vProfile, vSecret, True);
      oDialog.Show;
      for vPage := Low(TsgcTraderSettingsPage)
        to High(TsgcTraderSettingsPage) do
      begin
        oDialog.SelectPage(vPage);
        DoPump(400);
        DoSaveShot(DoShotName('settings_' +
          LowerCase(TsgcTraderSettingsDialog.PageCaption(vPage)), vTheme));
      end;
      oDialog.Hide;
    finally
      oDialog.Free;
    end;
  end;
end;

procedure TsgcTraderMainForm.DoShotsCredentials;
const
  CS_BROKER = 'qa-broker';
  CS_PROFILE = 'roundtrip';
var
  vIndex: Integer;
  vFile, vText: string;
  vProfile: TsgcTraderBrokerProfile;
  vSecret, vLoaded: TsgcTraderApiSecret;
  oSettings: TsgcTraderSettings;
  oDialog: TsgcTraderSettingsDialog;
  oLines: TStringList;
begin
  // the Brokers page code path against the test prefix of FCredentials and
  // settings of its own in the shots folder; never a real key
  oLines := TStringList.Create;
  oSettings := TsgcTraderSettings.Create(TPath.Combine(FShotsFolder,
    'credtest'));
  try
    try
      oLines.Add('target prefix: ' + FCredentials.TargetPrefix);
      vProfile.Broker := CS_BROKER;
      vProfile.Profile := CS_PROFILE;
      vProfile.Testnet := True;
      vSecret.ApiKey := 'QA-TEST-KEY-0123456789-not-a-real-key';
      vSecret.ApiSecret := 'QA-TEST-SECRET-9876543210-not-real';
      vSecret.Passphrase := 'QA-TEST-PASSPHRASE';
      // Cancel: a profile added and the dialog closed without OK
      oDialog := TsgcTraderSettingsDialog.CreateDialog(Self, oSettings,
        FCommands, FCredentials);
      try
        oDialog.StoreProfile(-1, vProfile, vSecret, True);
      finally
        oDialog.Free;
      end;
      oLines.Add('cancel stores nothing: ' +
        BoolToStr(not FCredentials.TryLoad(CS_BROKER, CS_PROFILE,
        vLoaded), True));
      // OK: the key to the Credential Manager, the profile to the settings
      oDialog := TsgcTraderSettingsDialog.CreateDialog(Self, oSettings,
        FCommands, FCredentials);
      try
        vIndex := oDialog.StoreProfile(-1, vProfile, vSecret, True);
        oLines.Add('status before OK: ' + oDialog.KeyStatus(vIndex));
        oLines.Add('apply: ' + BoolToStr(oDialog.Apply, True));
        oLines.Add('status after OK: ' + oDialog.KeyStatus(vIndex));
      finally
        oDialog.Free;
      end;
      oLines.Add('round trip equal: ' +
        BoolToStr(FCredentials.TryLoad(CS_BROKER, CS_PROFILE, vLoaded) and
        (vLoaded.ApiKey = vSecret.ApiKey) and
        (vLoaded.ApiSecret = vSecret.ApiSecret) and
        (vLoaded.Passphrase = vSecret.Passphrase), True));
      oSettings.Save;
      vFile := TPath.Combine(oSettings.Folder, 'settings.json');
      vText := '';
      if FileExists(vFile) then
        vText := TFile.ReadAllText(vFile);
      oLines.Add('settings file written: ' + BoolToStr(vText <> '', True));
      oLines.Add('settings file holds no secret: ' +
        BoolToStr((Pos(vSecret.ApiKey, vText) = 0) and (Pos(vSecret.ApiSecret,
        vText) = 0) and (Pos(vSecret.Passphrase, vText) = 0), True));
      oLines.Add('profile in settings: ' + oSettings.GetStr('brokers.p0.broker',
        '') + '/' + oSettings.GetStr('brokers.p0.profile', ''));
      // Remove and OK: the key is deleted
      oDialog := TsgcTraderSettingsDialog.CreateDialog(Self, oSettings,
        FCommands, FCredentials);
      try
        oLines.Add('profiles read back: ' + IntToStr(oDialog.ProfileCount));
        if oDialog.ProfileCount > 0 then
        begin
          oLines.Add('status read back: ' + oDialog.KeyStatus(0));
          oDialog.RemoveProfile(0);
        end;
        oLines.Add('apply remove: ' + BoolToStr(oDialog.Apply, True));
      finally
        oDialog.Free;
      end;
      oLines.Add('removed: ' + BoolToStr(not FCredentials.TryLoad(CS_BROKER,
        CS_PROFILE, vLoaded), True));
      oLines.Add('entries left under the prefix: ' +
        IntToStr(Length(FCredentials.List)));
    except
      on E: Exception do
        oLines.Add('error: ' + E.ClassName + ': ' + E.Message);
    end;
  finally
    // never leave a test entry behind
    try
      FCredentials.Delete(CS_BROKER, CS_PROFILE);
    except
      // nothing to delete
    end;
    oLines.SaveToFile(TPath.Combine(FShotsFolder, 'credentials.txt'));
    oSettings.Free;
    oLines.Free;
  end;
end;

procedure TsgcTraderMainForm.DoRunShots;
const
  CS_WIDTHS: array [0 .. 1] of Integer = (1366, 1920);
  CS_HEIGHTS: array [0 .. 1] of Integer = (768, 1080);
  CS_RATES: array [0 .. 1] of Integer = (30, 60);
var
  i, j: Integer;
  vStart, vCount, vElapsed: Int64;
  vPreset: TsgcTraderPreset;
  oLines: TStringList;
begin
  ForceDirectories(FShotsFolder);
  WindowState := wsNormal;
  DoPump(500);
  // the idle frame rate, per setting
  oLines := TStringList.Create;
  try
    for i := Low(CS_RATES) to High(CS_RATES) do
    begin
      FFrameTick.Hz := CS_RATES[i];
      DoPump(300);
      vCount := FFrameTick.TickCount;
      vStart := sgcTraderNowMs;
      DoPump(3000);
      vCount := FFrameTick.TickCount - vCount;
      vElapsed := sgcTraderNowMs - vStart;
      oLines.Add(Format('setting %d Hz: %d frames in %d ms = %.2f Hz idle',
        [CS_RATES[i], vCount, vElapsed, vCount * 1000.0 / vElapsed]));
    end;
    FFrameTick.Hz := 30;
    oLines.SaveToFile(TPath.Combine(FShotsFolder, 'tickrate.txt'));
  finally
    oLines.Free;
  end;
  for i := Low(CS_WIDTHS) to High(CS_WIDTHS) do
  begin
    SetBounds(Screen.WorkAreaLeft, Screen.WorkAreaTop, CS_WIDTHS[i],
      CS_HEIGHTS[i]);
    for vPreset := Low(TsgcTraderPreset) to High(TsgcTraderPreset) do
    begin
      DoApplyPreset(vPreset);
      FWorkspaceItem.Caption := 'Workspace: ' + sgcTraderPresetName(vPreset);
      for j := 0 to 1 do
      begin
        DoApplyTheme(j = 0);
        DoPump(400);
        DoSaveShot(TPath.Combine(FShotsFolder, Format('%s_%s_%dx%d.png',
          [sgcTraderPresetName(vPreset), IfThen(j = 0, 'dark', 'light'),
          CS_WIDTHS[i], CS_HEIGHTS[i]])));
      end;
    end;
  end;
  DoRunUIShots;
  DoShotsCredentials;
  Close;
end;

procedure TsgcTraderMainForm.WMShots(var aMessage: TMessage);
begin
  DoRunShots;
end;

end.
