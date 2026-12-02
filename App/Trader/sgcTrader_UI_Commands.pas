{ ***************************************************************************
  sgcTrader component

  written by eSeGeCe
  copyright © 2026
  Email : info@esegece.com
  Web : https://www.esegece.com
  *************************************************************************** }

unit sgcTrader_UI_Commands;

{$I sgcVer.inc}
// The command registry of the main window. A command has an id, a caption,
// a category, a hint, a default shortcut, an enabled callback and an execute
// callback. The registry is the source of the command palette
// (IsgcUICommandSource) and holds the keymap.
// Keymap: the settings key hotkeys.<commandId> holds a shortcut such as
// "Ctrl+Shift+X"; an empty string unbinds the command, no key means the
// default. Only the shortcuts that differ from the default are written.
// A shortcut works while any control of the main window has the focus,
// except while typing in an edit control: then only a shortcut with Ctrl or
// Alt runs its command.
// Reserved commands are the trading commands of later phases: listed and
// bindable on the Hotkeys page, never enabled and not in the palette.
// Symbols: SymbolsProvider fills the symbols matching the palette query; the
// palette lists them first, in the Symbols category, and OnSymbol runs when
// one is chosen. An empty query lists no symbol. A line "<symbol>=<caption>"
// shows the caption and passes the symbol part to OnSymbol. The provider
// matches and ranks the symbols: the palette keeps its order.

interface

uses
  Winapi.Windows, Winapi.Messages, System.SysUtils, System.Classes,
  System.Generics.Collections, Vcl.Controls, Vcl.StdCtrls, Vcl.Menus,
  // sgc
  sgcUICore_Canvas, sgcUICore_Commands, sgcNavigation_Palette,
  sgcNavigation_Palette_VCL, sgcTrader_Settings, sgcTrader_Hub;

const
  CS_TRADER_CMD_PALETTE = 'commandPalette';
  // + the preset name: workspacePresetClassic, workspacePresetPro, ...
  CS_TRADER_CMD_PRESET = 'workspacePreset';
  CS_TRADER_CMD_SAVE_AS = 'workspaceSaveAs';
  CS_TRADER_CMD_RESET = 'layoutReset';
  CS_TRADER_CMD_THEME = 'themeToggle';
  CS_TRADER_CMD_SETTINGS = 'settingsOpen';
  CS_TRADER_CMD_NOTIFICATIONS = 'notificationsShow';
  CS_TRADER_CMD_BUY_ASK = 'tradeBuyAtAsk';
  CS_TRADER_CMD_SELL_BID = 'tradeSellAtBid';
  CS_TRADER_CMD_CANCEL_ALL = 'tradeCancelAll';
  CS_TRADER_CMD_FLATTEN = 'tradeFlattenPosition';
  CS_TRADER_CMD_LOCK = 'tradeLock';
  CS_TRADER_CMD_UNLOCK = 'tradeUnlock';

  CS_TRADER_SET_HOTKEYS = 'hotkeys.';
  CS_TRADER_CATEGORY_SYMBOLS = 'Symbols';

type
  TsgcTraderCommandEnabled = reference to function: Boolean;
  TsgcTraderCommandExecute = reference to procedure;
  // fills aList with the symbols that match aQuery, the best match first
  TsgcTraderSymbolsProvider = reference to procedure(const aQuery: string;
    aList: TStrings);
  TsgcTraderSymbolExecute = reference to procedure(const aSymbol: string);

  TsgcTraderCommand = class
  private
    FId: string;
    FCaption: string;
    FCategory: string;
    FHint: string;
    FDefaultShortCut: TShortCut;
    FShortCut: TShortCut;
    FReserved: Boolean;
    FInPalette: Boolean;
    FOnEnabled: TsgcTraderCommandEnabled;
    FOnExecute: TsgcTraderCommandExecute;
  public
    // False for a reserved command, a command without OnExecute or one
    // whose OnEnabled returns False
    function IsEnabled: Boolean;
    // False when the command is not enabled
    function Execute: Boolean;
    property Id: string read FId;
    property Caption: string read FCaption;
    property Category: string read FCategory;
    property Hint: string read FHint;
    property DefaultShortCut: TShortCut read FDefaultShortCut;
    property ShortCut: TShortCut read FShortCut write FShortCut;
    property Reserved: Boolean read FReserved;
    property InPalette: Boolean read FInPalette write FInPalette;
    property OnEnabled: TsgcTraderCommandEnabled read FOnEnabled
      write FOnEnabled;
    property OnExecute: TsgcTraderCommandExecute read FOnExecute
      write FOnExecute;
  end;

  TsgcTraderCommands = class(TComponent, IsgcUICommandSource)
  private
    FItems: TObjectList<TsgcTraderCommand>;
    FPalette: TsgcVCLCommandPalette;
    FSymbols: TStringList;
    FSymbolsProvider: TsgcTraderSymbolsProvider;
    FOnSymbol: TsgcTraderSymbolExecute;
    function GetCount: Integer;
    function GetItem(aIndex: Integer): TsgcTraderCommand;
    function DoSymbolName(aIndex: Integer): string;
    function DoSymbolCaption(aIndex: Integer): string;
    procedure OnPaletteFilter(Sender: TObject; const aInfo: TsgcUICommandInfo;
      const aQuery: string; var aScore: Integer; var aAccept: Boolean);
  protected
    procedure Notification(aComponent: TComponent;
      Operation: TOperation); override;
    function CommandCount: Integer;
    function GetCommand(aIndex: Integer; var aInfo: TsgcUICommandInfo): Boolean;
    function GetCommandImage(aIndex: Integer; out aImage: TsgcUIImage): Boolean;
    function ExecuteCommand(aIndex: Integer): Boolean;
    procedure UpdateCommands;
  public
    constructor Create(aOwner: TComponent); override;
    destructor Destroy; override;
  public
    // aDefaultShortCut: "Ctrl+Shift+X" or '' for none
    function Add(const aId, aCaption, aCategory, aHint, aDefaultShortCut
      : string; const aOnExecute: TsgcTraderCommandExecute;
      const aOnEnabled: TsgcTraderCommandEnabled = nil): TsgcTraderCommand;
    function AddReserved(const aId, aCaption, aCategory, aHint, aDefaultShortCut
      : string): TsgcTraderCommand;
    function IndexOf(const aId: string): Integer;
    function Find(const aId: string): TsgcTraderCommand;
    // the command bound to aShortCut, aExceptId skipped; nil when none
    function FindShortCut(aShortCut: TShortCut; const aExceptId: string = '')
      : TsgcTraderCommand;
    function Execute(const aId: string): Boolean;
    // the bindings of aSettings (a duplicate keeps the first command)
    procedure LoadKeymap(aSettings: TsgcTraderSettings);
    procedure SaveKeymap(aSettings: TsgcTraderSettings);
    // every command back to its default shortcut
    procedure ResetKeymap;
    // a key of the main window: True when a command is bound to it (the key
    // is taken, a disabled command does nothing). aTyping: an edit control
    // has the focus, then only Ctrl and Alt shortcuts are taken
    function HandleKey(aKey: Word; aShift: TShiftState;
      aTyping: Boolean): Boolean;
    // the registry becomes a source of aPalette
    procedure AttachPalette(aPalette: TsgcVCLCommandPalette);
    property Count: Integer read GetCount;
    property Items[aIndex: Integer]: TsgcTraderCommand read GetItem; default;
    property SymbolsProvider: TsgcTraderSymbolsProvider read FSymbolsProvider
      write FSymbolsProvider;
    property OnSymbol: TsgcTraderSymbolExecute read FOnSymbol write FOnSymbol;
  end;

  // "Ctrl+Alt+Shift+K" order; '' for 0
function sgcTraderShortCutText(aShortCut: TShortCut): string;
// accepts the modifiers in any order and any case; 0 for '' or invalid text
function sgcTraderTextToShortCut(const aText: string): TShortCut;
// True when aShortCut has Ctrl or Alt: it also works while typing
function sgcTraderShortCutWhileTyping(aShortCut: TShortCut): Boolean;
// True when the focused control takes text (an edit, a combo box)
function sgcTraderFocusIsTyping: Boolean;

type
  // what the unlock trading command does with an UnlockTrading answer
  TsgcTraderUnlockStep = (tusUnlocked, tusConfirm, tusRefused);

  // registers "Unlock trading" (Trading, in the palette, no default hotkey)
function sgcTraderAddUnlockCommand(aCommands: TsgcTraderCommands;
  const aOnExecute: TsgcTraderCommandExecute;
  const aOnEnabled: TsgcTraderCommandEnabled = nil): TsgcTraderCommand;
// hrConfirm before the user confirmed: ask; accepted: unlocked; any other
// answer, hrConfirm after the confirmation too, is a refusal
function sgcTraderUnlockStep(const aResult: TsgcTraderHubResult;
  aConfirmed: Boolean): TsgcTraderUnlockStep;
// the text of a refused unlock, with the hub reason when there is one
function sgcTraderUnlockRefusalText(const aResult: TsgcTraderHubResult): string;

implementation

const
  CS_MODIFIERS = scShift or scCtrl or scAlt;
  CS_ID_COMMAND = 'cmd:';
  CS_ID_SYMBOL = 'sym:';
  CS_SYMBOL_BOOST = 1000000;

function sgcTraderShortCutText(aShortCut: TShortCut): string;
var
  vKey: string;
begin
  Result := '';
  vKey := Vcl.Menus.ShortCutToText(aShortCut and not CS_MODIFIERS);
  if (aShortCut = 0) or (vKey = '') then
    Exit;
  if aShortCut and scCtrl <> 0 then
    Result := Result + 'Ctrl+';
  if aShortCut and scAlt <> 0 then
    Result := Result + 'Alt+';
  if aShortCut and scShift <> 0 then
    Result := Result + 'Shift+';
  Result := Result + vKey;
end;

function sgcTraderTextToShortCut(const aText: string): TShortCut;
var
  vText, vPart: string;
  vShift: TShiftState;
  vKey: TShortCut;
  vPos: Integer;
begin
  Result := 0;
  vText := Trim(aText);
  vShift := [];
  while True do
  begin
    vPos := Pos('+', vText);
    // "+" as the key itself: Ctrl++
    if (vPos <= 1) or (vPos = Length(vText)) then
      Break;
    vPart := LowerCase(Trim(Copy(vText, 1, vPos - 1)));
    if vPart = 'ctrl' then
      Include(vShift, ssCtrl)
    else if vPart = 'alt' then
      Include(vShift, ssAlt)
    else if vPart = 'shift' then
      Include(vShift, ssShift)
    else
      Break;
    vText := Trim(Copy(vText, vPos + 1, MaxInt));
  end;
  if vText = '' then
    Exit;
  vKey := Vcl.Menus.TextToShortCut(vText);
  if (vKey = 0) or (vKey and CS_MODIFIERS <> 0) then
    Exit;
  Result := Vcl.Menus.ShortCut(Word(vKey), vShift);
end;

function sgcTraderShortCutWhileTyping(aShortCut: TShortCut): Boolean;
begin
  Result := aShortCut and (scCtrl or scAlt) <> 0;
end;

function sgcTraderAddUnlockCommand(aCommands: TsgcTraderCommands;
  const aOnExecute: TsgcTraderCommandExecute;
  const aOnEnabled: TsgcTraderCommandEnabled = nil): TsgcTraderCommand;
begin
  Result := aCommands.Add(CS_TRADER_CMD_UNLOCK, 'Unlock trading', 'Trading',
    'Allow new orders again after the kill switch (asks first)', '', aOnExecute,
    aOnEnabled);
end;

function sgcTraderUnlockStep(const aResult: TsgcTraderHubResult;
  aConfirmed: Boolean): TsgcTraderUnlockStep;
begin
  if aResult.Accepted then
    Result := tusUnlocked
  else if (aResult.Refusal = hrConfirm) and not aConfirmed then
    Result := tusConfirm
  else
    Result := tusRefused;
end;

function sgcTraderUnlockRefusalText(const aResult: TsgcTraderHubResult): string;
begin
  case aResult.Refusal of
    hrUnknownBroker:
      Result := 'No active broker';
    hrNotLive:
      Result := 'The broker is not live';
    hrInvalid:
      Result := 'Trading is not locked';
  else
    Result := 'Unlock refused';
  end;
  if aResult.Reason <> '' then
    Result := Result + ': ' + aResult.Reason;
end;

function sgcTraderFocusIsTyping: Boolean;
var
  vWnd: HWND;
  oControl: TWinControl;
  vCode: LRESULT;
begin
  Result := False;
  vWnd := GetFocus;
  if vWnd = 0 then
    Exit;
  oControl := FindControl(vWnd);
  if (oControl is TCustomEdit) or (oControl is TCustomComboBox) then
    Exit(True);
  vCode := SendMessage(vWnd, WM_GETDLGCODE, 0, 0);
  Result := vCode and (DLGC_HASSETSEL or DLGC_WANTCHARS) <> 0;
end;

{ TsgcTraderCommand }

function TsgcTraderCommand.IsEnabled: Boolean;
begin
  Result := not FReserved and Assigned(FOnExecute);
  if Result and Assigned(FOnEnabled) then
    Result := FOnEnabled();
end;

function TsgcTraderCommand.Execute: Boolean;
begin
  Result := IsEnabled;
  if Result then
    FOnExecute();
end;

{ TsgcTraderCommands }

constructor TsgcTraderCommands.Create(aOwner: TComponent);
begin
  inherited Create(aOwner);
  FItems := TObjectList<TsgcTraderCommand>.Create(True);
  FSymbols := TStringList.Create;
end;

destructor TsgcTraderCommands.Destroy;
begin
  FreeAndNil(FSymbols);
  FreeAndNil(FItems);
  inherited Destroy;
end;

function TsgcTraderCommands.GetCount: Integer;
begin
  Result := FItems.Count;
end;

function TsgcTraderCommands.GetItem(aIndex: Integer): TsgcTraderCommand;
begin
  Result := FItems[aIndex];
end;

function TsgcTraderCommands.Add(const aId, aCaption, aCategory, aHint,
  aDefaultShortCut: string; const aOnExecute: TsgcTraderCommandExecute;
  const aOnEnabled: TsgcTraderCommandEnabled = nil): TsgcTraderCommand;
begin
  if IndexOf(aId) >= 0 then
    raise EArgumentException.CreateFmt('The command %s exists already', [aId]);
  Result := TsgcTraderCommand.Create;
  FItems.Add(Result);
  Result.FId := aId;
  Result.FCaption := aCaption;
  Result.FCategory := aCategory;
  Result.FHint := aHint;
  Result.FDefaultShortCut := sgcTraderTextToShortCut(aDefaultShortCut);
  Result.FShortCut := Result.FDefaultShortCut;
  Result.FInPalette := True;
  Result.FOnExecute := aOnExecute;
  Result.FOnEnabled := aOnEnabled;
end;

function TsgcTraderCommands.AddReserved(const aId, aCaption, aCategory, aHint,
  aDefaultShortCut: string): TsgcTraderCommand;
begin
  Result := Add(aId, aCaption, aCategory, aHint, aDefaultShortCut, nil);
  Result.FReserved := True;
  Result.FInPalette := False;
end;

function TsgcTraderCommands.IndexOf(const aId: string): Integer;
var
  i: Integer;
begin
  Result := -1;
  for i := 0 to FItems.Count - 1 do
    if SameText(FItems[i].Id, aId) then
      Exit(i);
end;

function TsgcTraderCommands.Find(const aId: string): TsgcTraderCommand;
var
  vIndex: Integer;
begin
  Result := nil;
  vIndex := IndexOf(aId);
  if vIndex >= 0 then
    Result := FItems[vIndex];
end;

function TsgcTraderCommands.FindShortCut(aShortCut: TShortCut;
  const aExceptId: string = ''): TsgcTraderCommand;
var
  i: Integer;
begin
  Result := nil;
  if aShortCut = 0 then
    Exit;
  for i := 0 to FItems.Count - 1 do
    if (FItems[i].ShortCut = aShortCut) and not SameText(FItems[i].Id, aExceptId)
    then
      Exit(FItems[i]);
end;

function TsgcTraderCommands.Execute(const aId: string): Boolean;
var
  oCommand: TsgcTraderCommand;
begin
  oCommand := Find(aId);
  Result := (oCommand <> nil) and oCommand.Execute;
end;

procedure TsgcTraderCommands.LoadKeymap(aSettings: TsgcTraderSettings);
var
  i: Integer;
  vPath: string;
  oCommand: TsgcTraderCommand;
begin
  for i := 0 to FItems.Count - 1 do
  begin
    oCommand := FItems[i];
    vPath := CS_TRADER_SET_HOTKEYS + oCommand.Id;
    if aSettings.Exists(vPath) then
      oCommand.ShortCut := sgcTraderTextToShortCut(aSettings.GetStr(vPath, ''))
    else
      oCommand.ShortCut := oCommand.DefaultShortCut;
  end;
  // a hand edited file can bind one key twice: the first command keeps it
  for i := 0 to FItems.Count - 1 do
    if (FItems[i].ShortCut <> 0) and
      (FindShortCut(FItems[i].ShortCut, FItems[i].Id) <> nil) and
      (IndexOf(FindShortCut(FItems[i].ShortCut, FItems[i].Id).Id) < i) then
      FItems[i].ShortCut := 0;
end;

procedure TsgcTraderCommands.SaveKeymap(aSettings: TsgcTraderSettings);
var
  i: Integer;
  vPath: string;
begin
  for i := 0 to FItems.Count - 1 do
  begin
    vPath := CS_TRADER_SET_HOTKEYS + FItems[i].Id;
    if FItems[i].ShortCut = FItems[i].DefaultShortCut then
      aSettings.Remove(vPath)
    else
      aSettings.SetStr(vPath, sgcTraderShortCutText(FItems[i].ShortCut));
  end;
end;

procedure TsgcTraderCommands.ResetKeymap;
var
  i: Integer;
begin
  for i := 0 to FItems.Count - 1 do
    FItems[i].ShortCut := FItems[i].DefaultShortCut;
end;

function TsgcTraderCommands.HandleKey(aKey: Word; aShift: TShiftState;
  aTyping: Boolean): Boolean;
var
  vShortCut: TShortCut;
  oCommand: TsgcTraderCommand;
begin
  Result := False;
  if (aKey = 0) or (aKey = VK_SHIFT) or (aKey = VK_CONTROL) or (aKey = VK_MENU)
    or (aKey = VK_LWIN) or (aKey = VK_RWIN) then
    Exit;
  vShortCut := Vcl.Menus.ShortCut(aKey, aShift * [ssShift, ssCtrl, ssAlt]);
  if aTyping and not sgcTraderShortCutWhileTyping(vShortCut) then
    Exit;
  // Ctrl+Alt is AltGr on many keyboards: typing it writes a character
  if aTyping and (ssCtrl in aShift) and (ssAlt in aShift) then
    Exit;
  oCommand := FindShortCut(vShortCut);
  if oCommand = nil then
    Exit;
  Result := True;
  oCommand.Execute;
end;

procedure TsgcTraderCommands.AttachPalette(aPalette: TsgcVCLCommandPalette);
begin
  FPalette := aPalette;
  FPalette.FreeNotification(Self);
  FPalette.Sources.AddSource(Self);
  FPalette.OnFilter := OnPaletteFilter;
end;

procedure TsgcTraderCommands.Notification(aComponent: TComponent;
  Operation: TOperation);
begin
  inherited Notification(aComponent, Operation);
  if (Operation = opRemove) and (aComponent = FPalette) then
    FPalette := nil;
end;

function TsgcTraderCommands.DoSymbolName(aIndex: Integer): string;
begin
  Result := FSymbols[aIndex];
  if Pos('=', Result) > 0 then
    Result := FSymbols.Names[aIndex];
end;

function TsgcTraderCommands.DoSymbolCaption(aIndex: Integer): string;
begin
  Result := FSymbols[aIndex];
  if Pos('=', Result) > 0 then
    Result := FSymbols.ValueFromIndex[aIndex];
end;

procedure TsgcTraderCommands.OnPaletteFilter(Sender: TObject;
  const aInfo: TsgcUICommandInfo; const aQuery: string; var aScore: Integer;
  var aAccept: Boolean);
var
  i: Integer;
begin
  if aInfo.Category <> CS_TRADER_CATEGORY_SYMBOLS then
    Exit;
  // the provider matched the symbols of the query: they come first, in the
  // order of the provider
  aAccept := Trim(aQuery) <> '';
  if not aAccept then
    Exit;
  for i := 0 to FSymbols.Count - 1 do
    if CS_ID_SYMBOL + DoSymbolName(i) = aInfo.Id then
    begin
      aScore := CS_SYMBOL_BOOST + FSymbols.Count - i;
      Exit;
    end;
  aScore := aScore + CS_SYMBOL_BOOST;
end;

procedure TsgcTraderCommands.UpdateCommands;
var
  vQuery: string;
begin
  // the palette updates its sources once per query change: the symbols of
  // that query
  FSymbols.Clear;
  vQuery := '';
  if FPalette <> nil then
    vQuery := Trim(FPalette.Model.Query);
  if (vQuery <> '') and Assigned(FSymbolsProvider) then
    FSymbolsProvider(vQuery, FSymbols);
end;

function TsgcTraderCommands.CommandCount: Integer;
begin
  Result := FItems.Count + FSymbols.Count;
end;

function TsgcTraderCommands.GetCommand(aIndex: Integer;
  var aInfo: TsgcUICommandInfo): Boolean;
var
  oCommand: TsgcTraderCommand;
begin
  Result := (aIndex >= 0) and (aIndex < FItems.Count + FSymbols.Count);
  if not Result then
    Exit;
  sgcUIClearCommandInfo(aInfo);
  if aIndex < FItems.Count then
  begin
    oCommand := FItems[aIndex];
    aInfo.Id := CS_ID_COMMAND + oCommand.Id;
    aInfo.Caption := oCommand.Caption;
    aInfo.Category := oCommand.Category;
    aInfo.Hint := oCommand.Hint;
    aInfo.ShortCutText := sgcTraderShortCutText(oCommand.ShortCut);
    aInfo.Enabled := oCommand.IsEnabled;
    aInfo.Visible := oCommand.InPalette;
  end
  else
  begin
    aInfo.Id := CS_ID_SYMBOL + DoSymbolName(aIndex - FItems.Count);
    aInfo.Caption := DoSymbolCaption(aIndex - FItems.Count);
    aInfo.Category := CS_TRADER_CATEGORY_SYMBOLS;
  end;
end;

function TsgcTraderCommands.GetCommandImage(aIndex: Integer;
  out aImage: TsgcUIImage): Boolean;
begin
  Result := False;
end;

function TsgcTraderCommands.ExecuteCommand(aIndex: Integer): Boolean;
begin
  Result := False;
  if (aIndex >= 0) and (aIndex < FItems.Count) then
    Result := FItems[aIndex].Execute
  else if (aIndex >= FItems.Count) and (aIndex < FItems.Count + FSymbols.Count)
    and Assigned(FOnSymbol) then
  begin
    FOnSymbol(DoSymbolName(aIndex - FItems.Count));
    Result := True;
  end;
end;

end.
