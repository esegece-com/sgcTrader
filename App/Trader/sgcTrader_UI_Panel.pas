{ ***************************************************************************
  sgcTrader component

  written by eSeGeCe
  copyright © 2026
  Email : info@esegece.com
  Web : https://www.esegece.com
  *************************************************************************** }

unit sgcTrader_UI_Panel;

{$I sgcVer.inc}

interface

uses
  Winapi.Windows, System.SysUtils, System.Classes, System.Generics.Collections,
  Vcl.Graphics,
  Vcl.Controls, Vcl.Forms, Vcl.StdCtrls,
  // sgc
  sgcUICore_Theme, sgcUICore_Theme_VCL, sgcTrader_Hub, sgcTrader_UI_Notify;

type
  { shows the toast of a panel notice, see TsgcTraderPanel.DoNotify }
  TsgcTraderPanelNotifyEvent = procedure(Sender: TObject;
    aKind: TsgcTraderNotifyKind; const aTitle, aText: string) of object;

  { the base of every workspace panel: a frame hosted by a dock panel, driven
    by the UI frame tick and themed by the main window }
  TsgcTraderPanel = class(TFrame)
  private
    FTitle: string;
    FLinkColor: TsgcTraderLinkColor;
    FHub: TsgcTraderHub;
    FPlaceholders: TList<TLabel>;
    FOnNotify: TsgcTraderPanelNotifyEvent;
    FOffScreen: Boolean;
    FOffScreenMs: Int64;
    FDataReleased: Boolean;
    FLastTickMs: Int64;
  protected
    { a centred muted caption that fills aParent, themed by ApplyTheme }
    function DoNewPlaceholder(aParent: TWinControl;
      const aText: string): TLabel;
    { an information that needs no answer (a refusal, a result): a toast
      through OnNotify, never a modal dialog; written to the app log when
      OnNotify is not set. A question (Yes or No) stays a dialog. UI thread
      only }
    procedure DoNotify(aKind: TsgcTraderNotifyKind;
      const aTitle, aText: string);
    { called once when the panel has been off screen for
      CS_TRADER_PANEL_RELEASE_MS: drop the market data subscriptions and show
      the placeholder. The default keeps them }
    procedure DoReleaseMarketData; virtual;
    { called when the panel is on screen again after DoReleaseMarketData,
      right before its FrameTick: subscribe again at once; the placeholder
      stays until the first read }
    procedure DoAcquireMarketData; virtual;
  public
    constructor Create(aOwner: TComponent); override;
    destructor Destroy; override;
    { called on the UI thread once per frame; aNowMs is a monotonic clock in
      milliseconds }
    procedure FrameTick(aNowMs: Int64); virtual;
    procedure ApplyTheme(aTheme: TsgcUITheme); virtual;
    { True when the panel can be seen: Showing, its window visible and its
      top level window not minimized (a hidden dock tab, a collapsed auto
      hide side and a minimized main window are off screen) }
    function IsOnScreen: Boolean;
    { called by the frame tick once per frame, before FrameTick: False when
      the panel is off screen, it then skips FrameTick (no reads, no paints).
      Releases the market data after CS_TRADER_PANEL_RELEASE_MS off screen
      and acquires it again when the panel is shown; aShown is True on the
      first frame on screen again (the frame tick ticks it at once) }
    function UpdateOnScreen(aNowMs: Int64; out aShown: Boolean): Boolean;
    { latency sensitive panels (book, trades, chart, order entry) tick first
      in every frame; the others share what is left of the frame budget }
    function IsLatencySensitive: Boolean; virtual;
    property Title: string read FTitle write FTitle;
    property LinkColor: TsgcTraderLinkColor read FLinkColor write FLinkColor;
    { set by the main window when it creates the panel; the panel reads its
      data and sends its commands through the hub only, never to a broker }
    property Hub: TsgcTraderHub read FHub write FHub;
    { set by the main window when it creates the panel: shows the notices
      of DoNotify as toasts in the main window }
    property OnNotify: TsgcTraderPanelNotifyEvent read FOnNotify
      write FOnNotify;
    { the frame of the last FrameTick, kept by the frame tick }
    property LastTickMs: Int64 read FLastTickMs write FLastTickMs;
  end;

implementation

uses
  // sgc
  sgcTrader_Log;

const
  CS_TRADER_PANEL_LOG = 'Panel';
  // off screen this long: the panel drops its market data subscriptions
  CS_TRADER_PANEL_RELEASE_MS = 5000;

constructor TsgcTraderPanel.Create(aOwner: TComponent);
begin
  FPlaceholders := TList<TLabel>.Create;
  inherited Create(aOwner);
  FLinkColor := tlcNone;
end;

destructor TsgcTraderPanel.Destroy;
begin
  inherited;
  // the labels are owned (and freed) by the frame
  FPlaceholders.Free;
end;

function TsgcTraderPanel.DoNewPlaceholder(aParent: TWinControl;
  const aText: string): TLabel;
begin
  Result := TLabel.Create(Self);
  Result.Parent := aParent;
  Result.AutoSize := False;
  Result.Align := alClient;
  Result.Alignment := taCenter;
  Result.Layout := tlCenter;
  Result.Transparent := True;
  Result.Font.Size := 11;
  Result.Caption := aText;
  FPlaceholders.Add(Result);
end;

procedure TsgcTraderPanel.DoNotify(aKind: TsgcTraderNotifyKind;
  const aTitle, aText: string);
var
  vText: string;
begin
  if Assigned(FOnNotify) then
  begin
    FOnNotify(Self, aKind, aTitle, aText);
    Exit;
  end;
  // no main window (a test, a driver): the notice goes to the app log
  vText := FTitle + ': ' + aTitle + ': ' + aText;
  case aKind of
    tnkWarning:
      sgcTraderLog.Warn(CS_TRADER_PANEL_LOG, vText);
    tnkError:
      sgcTraderLog.Error(CS_TRADER_PANEL_LOG, vText);
  else
    sgcTraderLog.Info(CS_TRADER_PANEL_LOG, vText);
  end;
end;

procedure TsgcTraderPanel.FrameTick(aNowMs: Int64);
begin
  // no live content yet
end;

procedure TsgcTraderPanel.DoReleaseMarketData;
begin
  // no market data of its own
end;

procedure TsgcTraderPanel.DoAcquireMarketData;
begin
  // no market data of its own
end;

function TsgcTraderPanel.IsOnScreen: Boolean;
var
  vRoot: HWND;
begin
  Result := Showing and HandleAllocated and IsWindowVisible(Handle) and
    (Width > 0) and (Height > 0);
  if not Result then
    Exit;
  vRoot := GetAncestor(Handle, GA_ROOT);
  Result := (vRoot <> 0) and not IsIconic(vRoot);
  // MainFormOnTaskbar off: a minimized application window
  if Result and (Application <> nil) and (Application.Handle <> 0) then
    Result := not IsIconic(Application.Handle);
end;

function TsgcTraderPanel.UpdateOnScreen(aNowMs: Int64;
  out aShown: Boolean): Boolean;
begin
  aShown := False;
  Result := IsOnScreen;
  if Result then
  begin
    if FOffScreen then
    begin
      FOffScreen := False;
      aShown := True;
      if FDataReleased then
      begin
        FDataReleased := False;
        DoAcquireMarketData;
      end;
    end;
  end
  else if not FOffScreen then
  begin
    FOffScreen := True;
    FOffScreenMs := aNowMs;
  end
  else if not FDataReleased and
    (aNowMs - FOffScreenMs >= CS_TRADER_PANEL_RELEASE_MS) then
  begin
    FDataReleased := True;
    DoReleaseMarketData;
  end;
end;

function TsgcTraderPanel.IsLatencySensitive: Boolean;
begin
  Result := False;
end;

procedure TsgcTraderPanel.ApplyTheme(aTheme: TsgcUITheme);
var
  i: Integer;
  vDef: TsgcUIThemeDef;
begin
  vDef := sgcUIThemeDef(aTheme);
  ParentBackground := False;
  ParentColor := False;
  Color := sgcUIColorToVCL(vDef.Background);
  for i := 0 to FPlaceholders.Count - 1 do
    FPlaceholders[i].Font.Color := sgcUIColorToVCL(vDef.TextMuted);
end;

end.
