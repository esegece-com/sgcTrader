{ ***************************************************************************
  sgcTrader component

  written by eSeGeCe
  copyright © 2026
  Email : info@esegece.com
  Web : https://www.esegece.com
  *************************************************************************** }

unit sgcTrader_UI_Notify;

{$I sgcVer.inc}
// One application API for notifications: Notify files a notification in the
// inbox and, unless aToast is False, shows it as a toast over the main
// window. The inbox opens from the bell button of the toolbar, which shows
// the unread count. The severity colours come from the theme.
// An error cannot be dismissed from the inbox until it is read.
// Thread: Notify is called from the UI thread only, any other thread raises
// EsgcTraderNotify. The engine posts its events through the bus to the UI
// thread, which then calls Notify.

interface

uses
  Winapi.Windows, System.SysUtils, System.Classes, System.Types, Vcl.Controls,
  Vcl.Forms,
  // sgc
  sgcUICore_Theme, sgcUICore_Theme_VCL, sgcNavigation_Notification,
  sgcNavigation_Toast_VCL, sgcNavigation_Inbox_VCL;

type
  EsgcTraderNotify = class(Exception);

  TsgcTraderNotifyKind = (tnkInfo, tnkSuccess, tnkWarning, tnkError);

  TsgcTraderNotifier = class(TComponent)
  private
    FModel: TsgcNotificationModel;
    FToast: TsgcVCLToastManager;
    FPopup: TForm;
    FInbox: TsgcVCLNotificationInbox;
    FHiddenAt: UInt64;
    FOnUnreadChange: TNotifyEvent;
    procedure OnModelUnread(Sender: TObject);
    procedure OnModelNotification(Sender: TObject; aItem: TsgcNotificationItem;
      aChange: TsgcNotificationChange);
    procedure OnInboxDismissQuery(Sender: TObject; aItem: TsgcNotificationItem;
      var aAllow: Boolean);
    procedure OnPopupDeactivate(Sender: TObject);
    procedure OnPopupKeyDown(Sender: TObject; var Key: Word;
      Shift: TShiftState);
  public
    // aOwner is the main form: the toasts stack in its client area
    constructor Create(aOwner: TComponent); override;
    destructor Destroy; override;
  public
    // UI thread only
    procedure Notify(aKind: TsgcTraderNotifyKind; const aTitle, aText: string;
      aToast: Boolean = True);
    // opens the inbox with its top right corner at aTopRight (screen), or
    // closes it when it is open
    procedure ToggleInbox(const aTopRight: TPoint);
    procedure HideInbox;
    function InboxVisible: Boolean;
    function UnreadCount: Integer;
    procedure ApplyTheme(aTheme: TsgcUITheme);
    property Model: TsgcNotificationModel read FModel;
    property Toast: TsgcVCLToastManager read FToast;
    property Inbox: TsgcVCLNotificationInbox read FInbox;
    property OnUnreadChange: TNotifyEvent read FOnUnreadChange
      write FOnUnreadChange;
  end;

  // the notifier of the main window, nil before it is created
function sgcTraderNotifier: TsgcTraderNotifier;
// UI thread only: the same as sgcTraderNotifier.Notify, nothing when there
// is no notifier yet
procedure sgcTraderNotify(aKind: TsgcTraderNotifyKind;
  const aTitle, aText: string; aToast: Boolean = True);

implementation

uses
  System.Math;

const
  CS_SEVERITIES: array [TsgcTraderNotifyKind] of TsgcNotificationSeverity =
    (nsvInfo, nsvSuccess, nsvWarning, nsvError);
  CS_INBOX_WIDTH = 380;
  CS_INBOX_HEIGHT = 480;
  // the click on the bell that deactivated (closed) the inbox does not open
  // it again
  CS_INBOX_REOPEN_MS = 300;

var
  GNotifier: TsgcTraderNotifier;

function sgcTraderNotifier: TsgcTraderNotifier;
begin
  Result := GNotifier;
end;

procedure sgcTraderNotify(aKind: TsgcTraderNotifyKind;
  const aTitle, aText: string; aToast: Boolean = True);
begin
  if GNotifier <> nil then
    GNotifier.Notify(aKind, aTitle, aText, aToast);
end;

{ TsgcTraderNotifier }

constructor TsgcTraderNotifier.Create(aOwner: TComponent);
begin
  inherited Create(aOwner);
  FModel := TsgcNotificationModel.Create(Self);
  FModel.OnUnreadCountChange := OnModelUnread;
  FModel.OnNotification := OnModelNotification;
  FToast := TsgcVCLToastManager.Create(aOwner);
  FToast.Anchor := tanForm;
  FToast.Model := FModel;
  // Notify decides which notification is a toast
  FToast.AutoShow := False;
  FPopup := TForm.CreateNew(aOwner);
  FPopup.BorderStyle := bsNone;
  FPopup.KeyPreview := True;
  if aOwner is TCustomForm then
  begin
    FPopup.PopupMode := pmExplicit;
    FPopup.PopupParent := TCustomForm(aOwner);
  end;
  FPopup.OnDeactivate := OnPopupDeactivate;
  FPopup.OnKeyDown := OnPopupKeyDown;
  FInbox := TsgcVCLNotificationInbox.Create(FPopup);
  FInbox.Parent := FPopup;
  FInbox.Align := alClient;
  FInbox.AlignWithMargins := True;
  FInbox.Margins.SetBounds(1, 1, 1, 1);
  FInbox.Model := FModel;
  FInbox.OnDismissQuery := OnInboxDismissQuery;
  if GNotifier = nil then
    GNotifier := Self;
end;

destructor TsgcTraderNotifier.Destroy;
begin
  if GNotifier = Self then
    GNotifier := nil;
  inherited Destroy;
end;

procedure TsgcTraderNotifier.Notify(aKind: TsgcTraderNotifyKind;
  const aTitle, aText: string; aToast: Boolean = True);
var
  oItem: TsgcNotificationItem;
begin
  if GetCurrentThreadId <> MainThreadID then
    raise EsgcTraderNotify.Create
      ('Notify is called from the UI thread only: post through the bus');
  oItem := FModel.Add(aTitle, aText, CS_SEVERITIES[aKind]);
  // an error stays in the inbox until it is read
  if aKind = tnkError then
    oItem.CanDismiss := False;
  if aToast then
    FToast.ShowNotification(oItem);
end;

procedure TsgcTraderNotifier.OnModelNotification(Sender: TObject;
  aItem: TsgcNotificationItem; aChange: TsgcNotificationChange);
begin
  if (aChange = ncgRead) and (aItem <> nil) and not aItem.CanDismiss then
    aItem.CanDismiss := True;
end;

procedure TsgcTraderNotifier.OnInboxDismissQuery(Sender: TObject;
  aItem: TsgcNotificationItem; var aAllow: Boolean);
begin
  if (aItem <> nil) and (aItem.Severity = nsvError) and not aItem.Read then
    aAllow := False;
end;

procedure TsgcTraderNotifier.OnModelUnread(Sender: TObject);
begin
  if Assigned(FOnUnreadChange) then
    FOnUnreadChange(Self);
end;

procedure TsgcTraderNotifier.ToggleInbox(const aTopRight: TPoint);
var
  vWork: TRect;
  vPPI: Integer;
  oMonitor: TMonitor;
begin
  if FPopup.Visible then
  begin
    HideInbox;
    Exit;
  end;
  if GetTickCount64 - FHiddenAt < CS_INBOX_REOPEN_MS then
    Exit;
  oMonitor := Screen.MonitorFromPoint(aTopRight, mdNearest);
  vWork := oMonitor.WorkareaRect;
  vPPI := oMonitor.PixelsPerInch;
  FPopup.Width := MulDiv(CS_INBOX_WIDTH, vPPI, 96);
  FPopup.Height := Min(MulDiv(CS_INBOX_HEIGHT, vPPI, 96),
    vWork.Bottom - aTopRight.Y - 8);
  FPopup.Left := Max(vWork.Left, aTopRight.X - FPopup.Width);
  FPopup.Top := aTopRight.Y + 2;
  FPopup.Show;
end;

procedure TsgcTraderNotifier.HideInbox;
begin
  if FPopup.Visible then
    FPopup.Hide;
  FHiddenAt := GetTickCount64;
end;

function TsgcTraderNotifier.InboxVisible: Boolean;
begin
  Result := FPopup.Visible;
end;

function TsgcTraderNotifier.UnreadCount: Integer;
begin
  Result := FModel.UnreadCount;
end;

procedure TsgcTraderNotifier.OnPopupDeactivate(Sender: TObject);
begin
  HideInbox;
end;

procedure TsgcTraderNotifier.OnPopupKeyDown(Sender: TObject; var Key: Word;
  Shift: TShiftState);
begin
  if Key = VK_ESCAPE then
  begin
    Key := 0;
    HideInbox;
  end;
end;

procedure TsgcTraderNotifier.ApplyTheme(aTheme: TsgcUITheme);
begin
  FToast.Theme := aTheme;
  FInbox.Theme := aTheme;
  FPopup.Color := sgcUIColorToVCL(sgcUIThemeDef(aTheme).Border);
end;

end.
