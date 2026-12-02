
{ sgcTrader: compiler and edition defines. sgcTrader is built with
  Delphi 13 only. }

{$IFDEF VER370} { Delphi  13 }
  {$DEFINE D2006}
  {$DEFINE D2007}
  {$DEFINE D2009}
  {$DEFINE D2010}
  {$DEFINE DXE}
  {$DEFINE DXE2}
  {$DEFINE DXE3}
  {$DEFINE DXE4}
  {$DEFINE DXE5}
  {$DEFINE DXE6}
  {$DEFINE DXE7}
  {$DEFINE DXE8}
  {$DEFINE D10}
  {$DEFINE D10_1}
  {$DEFINE D10_2}
  {$DEFINE D10_3}
  {$DEFINE D10_4}
  {$DEFINE D11}
  {$DEFINE D12}
  {$DEFINE D13}
{$ENDIF}

{ Indy: sgcTrader is always built with SGC_CUSTOM_INDY, so sgcWebSockets
  raises the exceptions of its own Indy fork (sgcIdException). SGC_INDY
  selects the units of that fork here too, as the sgcVer.inc of the
  library does, so a class test sees the class the library raises }
{$IFDEF SGC_CUSTOM_INDY}
  {$DEFINE SGC_INDY}
{$ENDIF}

{ edition: SGC_TRIAL is passed by the trial build; SGC_COMMUNITY selects the free edition }
{.$DEFINE SGC_COMMUNITY}
{$IFDEF SGC_COMMUNITY}
  {$UNDEF SGC_TRIAL}
{$ENDIF}
