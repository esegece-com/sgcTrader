{ ***************************************************************************
  sgcTrader component

  written by eSeGeCe
  copyright © 2026
  Email : info@esegece.com
  Web : https://www.esegece.com
  *************************************************************************** }

unit sgcTrader_Timeouts;

{$I sgcVer.inc}

interface

uses
  // sgc
  sgcWebSocket, sgcHTTP_API;

const
  { bound of the TCP connect and of the TLS handshake of a WebSocket client.
    The library passes ConnectTimeout to the connect (0 is a blocking connect,
    about 21 s on Windows) and to the SChannel handshake (0 is 30 s), see
    sgcTCP_Client SetActive and sgcSSL_SChannel_Indy SSLStart }
  CS_SGCTRADER_CONNECT_TIMEOUT_MS = 10000;
  { idle bound of one read of a REST answer: 0, the library default, waits for
    ever on a peer that accepted the request and never answers. Well above the
    time any venue takes to answer, so a slow answer is not cut }
  CS_SGCTRADER_REST_READ_TIMEOUT_MS = 30000;

  { a WebSocket client of an adapter: the connect and the TLS handshake are
    bounded, a failed attempt ends and the WatchDog retries it. ReadTimeout
    stays -1: the client then polls its socket and a connected stream that is
    quiet for long is never cut. The HTTP upgrade answer has no bound in the
    library, the silence watch of the adapter covers it }
procedure sgcTraderSetConnectTimeouts(aClient: TsgcWebSocketClient);
{ a REST client of an adapter: a request whose answer never comes fails }
procedure sgcTraderSetRestTimeouts(aClient: TsgcHTTPAPI_client);

implementation

procedure sgcTraderSetConnectTimeouts(aClient: TsgcWebSocketClient);
begin
  aClient.ConnectTimeout := CS_SGCTRADER_CONNECT_TIMEOUT_MS;
end;

procedure sgcTraderSetRestTimeouts(aClient: TsgcHTTPAPI_client);
begin
  aClient.ReadTimeout := CS_SGCTRADER_REST_READ_TIMEOUT_MS;
end;

end.
