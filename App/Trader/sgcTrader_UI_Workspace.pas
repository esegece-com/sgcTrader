{ ***************************************************************************
  sgcTrader component

  written by eSeGeCe
  copyright © 2026
  Email : info@esegece.com
  Web : https://www.esegece.com
  *************************************************************************** }

unit sgcTrader_UI_Workspace;

{$I sgcVer.inc}
// Workspaces: the dock layouts of the main window. The four presets are
// sgcDock layout texts (format sgcDock, version 1) built here; a named
// workspace is a SaveLayout text in
// %LOCALAPPDATA%\sgcTrader\workspaces\<name>.json. Sizes are DIPs: the tool
// columns keep their size and the document area (the chart) takes the rest,
// so the presets read well at 1366x768 and at 1920x1080.

interface

uses
  System.SysUtils, System.Classes, System.IOUtils;

type
  TsgcTraderPreset = (tpClassic, tpPro, tpScalper, tpFutures);

const
  { dock panel names, the persistence keys of the layouts }
  CS_TRADER_PANEL_CHART = 'chart';
  CS_TRADER_PANEL_CHART2 = 'chart2';
  CS_TRADER_PANEL_ORDERBOOK = 'orderbook';
  CS_TRADER_PANEL_TRADES = 'trades';
  CS_TRADER_PANEL_WATCHLIST = 'watchlist';
  CS_TRADER_PANEL_ORDERENTRY = 'orderentry';
  CS_TRADER_PANEL_ACCOUNT = 'account';
  { the width in DIPs of the watchlist, docked (Classic, Futures) or auto
    hidden (Pro, Scalper) }
  CS_TRADER_WATCH_WIDTH = 260;

function sgcTraderPresetName(aPreset: TsgcTraderPreset): string;
function sgcTraderPresetByName(const aName: string;
  out aPreset: TsgcTraderPreset): Boolean;
{ the sgcDock layout text of a preset }
function sgcTraderPresetLayout(aPreset: TsgcTraderPreset): string;
{ %LOCALAPPDATA%\sgcTrader }
function sgcTraderDataFolder: string;
function sgcTraderWorkspaceFolder: string;
function sgcTraderWorkspaceFile(const aName: string): string;
{ 1 to 40 letters, digits, spaces, '-' or '_', not starting with a space }
function sgcTraderValidWorkspaceName(const aName: string): Boolean;
{ True when every name of aNames is a panel name in aText }
function sgcTraderLayoutHasPanels(const aText: string;
  const aNames: array of string): Boolean;
{ the saved workspaces that are not presets, sorted }
function sgcTraderSavedWorkspaces: TArray<string>;

implementation

const
  CS_PRESET_NAMES: array [TsgcTraderPreset] of string = ('Classic', 'Pro',
    'Scalper', 'Futures');

function sgcTraderPresetName(aPreset: TsgcTraderPreset): string;
begin
  Result := CS_PRESET_NAMES[aPreset];
end;

function sgcTraderPresetByName(const aName: string;
  out aPreset: TsgcTraderPreset): Boolean;
var
  vPreset: TsgcTraderPreset;
begin
  Result := False;
  aPreset := tpClassic;
  for vPreset := Low(TsgcTraderPreset) to High(TsgcTraderPreset) do
    if SameText(aName, CS_PRESET_NAMES[vPreset]) then
    begin
      aPreset := vPreset;
      Result := True;
      Exit;
    end;
end;

{ layout builders: aSize 0 = the fill child of its split, -1 = the root }

function DoSizeText(aSize: Integer): string;
begin
  if aSize = 0 then
    Result := '"fill":true'
  else
    Result := Format('"size":%d', [aSize]);
end;

function DoGroup(const aPanel: string; aSize: Integer): string;
begin
  Result := Format('{"type":"group",%s,"active":"%s","panels":["%s"]}',
    [DoSizeText(aSize), aPanel, aPanel]);
end;

function DoDocuments(const aPanel: string; aSize: Integer): string;
begin
  Result := Format
    ('{"type":"documents",%s,"active":"%s","panels":["%s"],"pinned":[]}',
    [DoSizeText(aSize), aPanel, aPanel]);
end;

function DoSplit(aVertical: Boolean; aSize: Integer;
  const aChildren: array of string): string;
var
  i: Integer;
begin
  if aVertical then
    Result := '{"type":"split","orientation":"vertical"'
  else
    Result := '{"type":"split","orientation":"horizontal"';
  if aSize >= 0 then
    Result := Result + ',' + DoSizeText(aSize);
  Result := Result + ',"children":[';
  for i := Low(aChildren) to High(aChildren) do
  begin
    if i > Low(aChildren) then
      Result := Result + ',';
    Result := Result + aChildren[i];
  end;
  Result := Result + ']}';
end;

function DoLayout(const aRoot: string; aChart2, aWatchDocked: Boolean): string;
var
  vHidden, vLeft: string;
begin
  // the second chart exists only in Pro; a preset without the watchlist in
  // its root keeps it auto hidden on the left edge, so the chart keeps the
  // width
  if aChart2 then
    vHidden := ''
  else
    vHidden := Format('{"name":"%s","side":"document"}',
      [CS_TRADER_PANEL_CHART2]);
  if aWatchDocked then
    vLeft := ''
  else
    vLeft := Format('{"size":%d,"panels":["%s"]}',
      [CS_TRADER_WATCH_WIDTH, CS_TRADER_PANEL_WATCHLIST]);
  Result := '{"format":"sgcDock","version":1,"root":' + aRoot +
    ',"autoHide":{"left":[' + vLeft +
    '],"top":[],"right":[],"bottom":[]},"floats":[],"maximized":"",' +
    '"activePanel":"' + CS_TRADER_PANEL_CHART + '","hidden":[' + vHidden + ']}';
end;

function DoClassic(aAccountSize, aEntrySize: Integer): string;
begin
  // the watchlist docked on the left, full height | chart | book over
  // trades, account below chart and book, order entry full height
  Result := DoLayout(DoSplit(False, -1, [DoGroup(CS_TRADER_PANEL_WATCHLIST,
    CS_TRADER_WATCH_WIDTH), DoSplit(True, 0, [DoSplit(False, 0,
    [DoDocuments(CS_TRADER_PANEL_CHART, 0), DoSplit(True, 300,
    [DoGroup(CS_TRADER_PANEL_ORDERBOOK, 0), DoGroup(CS_TRADER_PANEL_TRADES,
    250)])]), DoGroup(CS_TRADER_PANEL_ACCOUNT, aAccountSize)]),
    DoGroup(CS_TRADER_PANEL_ORDERENTRY, aEntrySize)]), False, True);
end;

function DoPro: string;
begin
  // two charts side by side, a full height DOM book, account below them;
  // trades over the order entry on the right
  Result := DoLayout(DoSplit(False, -1,
    [DoSplit(True, 0, [DoSplit(False, 0, [DoDocuments(CS_TRADER_PANEL_CHART, 0),
    DoDocuments(CS_TRADER_PANEL_CHART2, 400), DoGroup(CS_TRADER_PANEL_ORDERBOOK,
    260)]), DoGroup(CS_TRADER_PANEL_ACCOUNT, 200)]), DoSplit(True, 290,
    [DoGroup(CS_TRADER_PANEL_TRADES, 0), DoGroup(CS_TRADER_PANEL_ORDERENTRY,
    390)])]), True, False);
end;

function DoScalper: string;
begin
  // a wide book and the tape first, a small chart, the order entry; a short
  // account strip below
  Result := DoLayout(DoSplit(True, -1,
    [DoSplit(False, 0, [DoGroup(CS_TRADER_PANEL_ORDERBOOK, 400),
    DoGroup(CS_TRADER_PANEL_TRADES, 280), DoDocuments(CS_TRADER_PANEL_CHART, 0),
    DoGroup(CS_TRADER_PANEL_ORDERENTRY, 280)]), DoGroup(CS_TRADER_PANEL_ACCOUNT,
    180)]), False, False);
end;

function sgcTraderPresetLayout(aPreset: TsgcTraderPreset): string;
begin
  case aPreset of
    tpPro:
      Result := DoPro;
    tpScalper:
      Result := DoScalper;
    tpFutures:
      // Classic with a taller account (positions matter most)
      Result := DoClassic(320, 300);
  else
    Result := DoClassic(220, 290);
  end;
end;

function sgcTraderDataFolder: string;
var
  vBase: string;
begin
  vBase := GetEnvironmentVariable('LOCALAPPDATA');
  if vBase = '' then
    vBase := TPath.GetHomePath;
  Result := TPath.Combine(vBase, 'sgcTrader');
end;

function sgcTraderWorkspaceFolder: string;
begin
  Result := TPath.Combine(sgcTraderDataFolder, 'workspaces');
end;

function sgcTraderWorkspaceFile(const aName: string): string;
begin
  Result := TPath.Combine(sgcTraderWorkspaceFolder, aName + '.json');
end;

function sgcTraderValidWorkspaceName(const aName: string): Boolean;
var
  i: Integer;
begin
  Result := (Length(aName) >= 1) and (Length(aName) <= 40) and
    (aName[1] <> ' ');
  if not Result then
    Exit;
  for i := 1 to Length(aName) do
    if not CharInSet(aName[i], ['A' .. 'Z', 'a' .. 'z', '0' .. '9', ' ', '-',
      '_']) then
    begin
      Result := False;
      Exit;
    end;
end;

function sgcTraderLayoutHasPanels(const aText: string;
  const aNames: array of string): Boolean;
var
  i: Integer;
begin
  Result := aText <> '';
  for i := Low(aNames) to High(aNames) do
    if Pos('"' + aNames[i] + '"', aText) = 0 then
    begin
      Result := False;
      Exit;
    end;
end;

function sgcTraderSavedWorkspaces: TArray<string>;
var
  vFile, vName: string;
  vPreset: TsgcTraderPreset;
  oList: TStringList;
begin
  Result := nil;
  if not TDirectory.Exists(sgcTraderWorkspaceFolder) then
    Exit;
  oList := TStringList.Create;
  try
    oList.Sorted := True;
    oList.Duplicates := dupIgnore;
    oList.CaseSensitive := False;
    for vFile in TDirectory.GetFiles(sgcTraderWorkspaceFolder, '*.json') do
    begin
      vName := TPath.GetFileNameWithoutExtension(vFile);
      if sgcTraderValidWorkspaceName(vName) and not sgcTraderPresetByName(vName,
        vPreset) then
        oList.Add(vName);
    end;
    Result := oList.ToStringArray;
  finally
    oList.Free;
  end;
end;

end.
