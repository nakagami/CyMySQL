import asyncio
import socket
import ssl
import struct
import sys
from typing import TYPE_CHECKING, Any

from ..charset import charset_by_name
from ..connections import (
    Connection,
    _xor,
    byte2int,
    int2bytes,
    pack_int24,
)
from ..constants import CLIENT, COMMAND
from ..err import InterfaceError, OperationalError
from ..packet import MysqlPacket
from .cursors import AsyncCursor
from .result import AsyncMySQLResult
from .socketwrapper import AsyncSocketWrapper

if TYPE_CHECKING:
    from .cursors import AsyncCursor


class AsyncConnection(Connection):
    def __init__(self, *args: Any, **kwargs: Any) -> None:
        if kwargs.get("loop"):
            self.loop = kwargs.get("loop")
            del kwargs["loop"]
        else:
            self.loop = asyncio.get_event_loop()
        super().__init__(*args, **kwargs)
        self.last_usage = self.loop.time()

    def _connect(self) -> None:
        self.socket = AsyncSocketWrapper(self._get_socket(), self.compress)

    async def _initialize(self) -> None:
        self.socket.setblocking(False)
        await self._get_server_information()
        await self._request_authentication()
        await self.set_charset(self.charset)

        await self.autocommit(False)

        if self.sql_mode is not None:
            c = self.cursor()
            await c.execute("SET sql_mode=%s", (self.sql_mode,))

        if self.init_command is not None:
            c = self.cursor()
            await c.execute(self.init_command)

            await self.commit()

    async def close(self) -> None:
        ''' Send the quit message and close the socket '''
        if self.socket is None:
            return
        send_data = b'\x01\x00\x00\x00' + int2bytes(COMMAND.COM_QUIT)
        try:
            await self.socket.send_packet(send_data, self.loop)
        except (OSError, socket.error):
            pass
        self.socket.close()
        self.socket = None

    async def autocommit(self, value: bool) -> None:
        ''' Set whether or not to commit after every execute() '''
        self.autocommit_mode = bool(value)
        if value:
            q = "SET AUTOCOMMIT = 1"
        else:
            q = "SET AUTOCOMMIT = 0"
        try:
            await self._execute_command(COMMAND.COM_QUERY, q)
            await self.read_packet()
        except:
            exc, value, tb = sys.exc_info()
            self.errorhandler(None, exc, value)

    async def commit(self) -> None:
        ''' Commit changes to stable storage '''
        try:
            await self._execute_command(COMMAND.COM_QUERY, "COMMIT")
            await self.read_packet()
        except:
            exc, value, tb = sys.exc_info()
            self.errorhandler(None, exc, value)

    async def rollback(self) -> None:
        ''' Roll back the current transaction '''
        try:
            await self._execute_command(COMMAND.COM_QUERY, "ROLLBACK")
            await self.read_packet()
        except:
            exc, value, tb = sys.exc_info()
            self.errorhandler(None, exc, value)

    def cursor(self, cursor: type[AsyncCursor] | None = None) -> AsyncCursor:
        self.last_usage = self.loop.time()
        if cursor is None:
            cursor = self.cursorclass
        if cursor is None:
            cursor = AsyncCursor
        return cursor(self)

    async def __aenter__(self) -> 'AsyncConnection':
        return self

    async def __aexit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        if self.socket is not None:
            await self.close()

    # The following methods are INTERNAL USE ONLY (called from Cursor)
    async def query(self, sql: str | bytes) -> None:
        await self._execute_command(COMMAND.COM_QUERY, sql)
        self._result = AsyncMySQLResult(self)
        await self._result.read_result()

    async def next_result(self) -> None:
        self._result = AsyncMySQLResult(self)
        await self._result.read_result()

    def affected_rows(self) -> int:
        if self._result:
            return self._result._affected_rows
        else:
            return 0

    async def kill(self, thread_id: int) -> bool:
        arg = struct.pack('<I', thread_id)
        try:
            await self._execute_command(COMMAND.COM_PROCESS_KILL, arg)
            pkt = await self.read_packet()
            return pkt.is_ok_packet()
        except:
            exc, value, tb = sys.exc_info()
            self.errorhandler(None, exc, value)
        return False

    async def ping(self, reconnect: bool = False) -> bool | None:
        ''' Check if the server is alive '''
        try:
            await self._execute_command(COMMAND.COM_PING, "")
            pkt = await self.read_packet()
            return pkt.is_ok_packet()
        except:
            if reconnect:
                await self._connect()
                await self._initialize()
                return await self.ping(False)
            else:
                exc, value, tb = sys.exc_info()
                self.errorhandler(None, exc, value)
                return

    async def set_charset(self, charset: str) -> None:
        try:
            if charset:
                await self._execute_command(COMMAND.COM_QUERY, "SET NAMES %s" %
                                      self.escape(charset))
                await self.read_packet()
                self.charset = charset
        except:
            exc, value, tb = sys.exc_info()
            self.errorhandler(None, exc, value)

    async def read_packet(self) -> MysqlPacket:
        """Read an entire "mysql packet" in its entirety from the network
        and return a MysqlPacket type that represents the results."""
        return MysqlPacket(await self.socket.recv_packet(self.loop), self.charset, self.encoding)

    async def _request_authentication(self) -> None:
        if self.user is None:
            raise ValueError("Did not specify a username")

        next_packet = 1

        charset_id = charset_by_name(self.charset).id
        user = self.user.encode(self.encoding)

        data_init = (
            struct.pack('<i', self.client_flag) +
            struct.pack("<I", 1) +
            int2bytes(charset_id) + int2bytes(0)*23
        )

        if self.ssl:
            if not (self.server_capabilities & CLIENT.SSL):
                raise OperationalError(2047, "Server does not support SSL")
            data = pack_int24(len(data_init)) + int2bytes(next_packet) + data_init
            await self.socket.send_uncompress_packet(data, self.loop)
            next_packet += 1
            server_hostname = self.host if (self.ctx and self.ctx.check_hostname) else None
            self.socket._sock = self.ctx.wrap_socket(
                self.socket._sock, server_hostname=server_hostname, do_handshake_on_connect=False
            )
            while True:
                try:
                    self.socket._sock.do_handshake()
                    break
                except (ssl.SSLWantReadError, BlockingIOError):
                    future = self.loop.create_future()
                    fd = self.socket._sock.fileno()
                    self.loop.add_reader(fd, lambda: (self.loop.remove_reader(fd), not future.done() and future.set_result(None)))
                    try:
                        await future
                    finally:
                        self.loop.remove_reader(fd)
                except ssl.SSLWantWriteError:
                    future = self.loop.create_future()
                    fd = self.socket._sock.fileno()
                    self.loop.add_writer(fd, lambda: (self.loop.remove_writer(fd), not future.done() and future.set_result(None)))
                    try:
                        await future
                    finally:
                        self.loop.remove_writer(fd)

        data = data_init + user + int2bytes(0)
        authresp = self._scramble()

        if self.server_capabilities & CLIENT.SECURE_CONNECTION:
            data += int2bytes(len(authresp)) + authresp
        else:
            data += authresp + int2bytes(0)

        if self.db and self.server_capabilities & CLIENT.CONNECT_WITH_DB:
            data += self.db.encode(self.encoding) + int2bytes(0)

        if self.server_capabilities & CLIENT.PLUGIN_AUTH:
            data += self.auth_plugin_name.encode(self.encoding) + int2bytes(0)

        if self.server_capabilities & CLIENT.ZSTD_COMPRESSION_ALGORITHM:
            data += int2bytes(self.zstd_compression_level)

        data = pack_int24(len(data)) + int2bytes(next_packet) + data
        next_packet += 2

        await self.socket.send_uncompress_packet(data, self.loop)
        auth_packet = await self.socket.recv_uncompress_packet(self.loop)

        if auth_packet[0] == 0xfe:  # EOF packet
            # AuthSwitchRequest
            # https://dev.mysql.com/doc/internals/en/connection-phase-packets.html#packet-Protocol::AuthSwitchRequest
            i = auth_packet.find(b'\0', 1)
            self.auth_plugin_name = auth_packet[1:i].decode('utf-8')
            j = auth_packet.find(b'\0', i + 1)
            self.salt = auth_packet[i + 1:j]
            data = self._scramble()
            data = pack_int24(len(data)) + int2bytes(next_packet) + data
            next_packet += 2
            await self.socket.send_uncompress_packet(data, self.loop)
            auth_packet = await self.socket.recv_uncompress_packet(self.loop)

        if self.auth_plugin_name == 'caching_sha2_password':
            await self._caching_sha2_authentication2(auth_packet, next_packet)

    async def _execute_command(self, command: int, sql: str | bytes) -> None:
        if not self.socket:
            self.errorhandler(None, InterfaceError, (-1, 'socket not found'))

        if isinstance(sql, str):
            sql = sql.encode(self.encoding)

        if len(sql) + 1 > 0xffffff:
            raise ValueError('Sending query packet is too large')
        prelude = struct.pack('<i', len(sql)+1) + int2bytes(command)
        await self.socket.send_packet(prelude + sql, self.loop)

    async def _caching_sha2_authentication2(self, auth_packet: bytes, next_packet: int) -> None:
        # https://dev.mysql.com/doc/dev/mysql-server/latest/page_caching_sha2_authentication_exchanges.html
        if auth_packet == b'\x01\x03':   # fast_auth_success
            await self.socket.recv_uncompress_packet(self.loop)
            return

        # perform_full_authentication
        assert auth_packet == b'\x01\x04'

        if self.ssl or self.unix_socket:
            data = self.password.encode(self.encoding) + b'\x00'
        else:
            # request_public_key
            data = b'\x02'
            data = pack_int24(len(data)) + int2bytes(next_packet) + data
            next_packet += 2
            await self.socket.send_uncompress_packet(data, self.loop)
            response = MysqlPacket(await self.socket.recv_uncompress_packet(self.loop), self.charset, self.encoding)
            public_pem = response.get_all_data()[1:]

            from Crypto.PublicKey import RSA
            from Crypto.Cipher import PKCS1_OAEP
            key = RSA.importKey(public_pem)
            cipher = PKCS1_OAEP.new(key)
            password = self.password.encode(self.encoding) + b'\x00'
            data = cipher.encrypt(_xor(password, self.salt))

        data = pack_int24(len(data)) + int2bytes(next_packet) + data
        next_packet += 2
        await self.socket.send_uncompress_packet(data, self.loop)

        await self.socket.recv_uncompress_packet(self.loop)

    async def _get_server_information(self) -> None:
        # https://dev.mysql.com/doc/internals/en/connection-phase-packets.html#packet-Protocol::Handshake
        i = 0
        data = await self.socket.recv_uncompress_packet(self.loop)

        self.protocol_version = byte2int(data[i:i+1])
        i += 1
        str_end = data.find(int2bytes(0), i)
        self.server_version = data[i:str_end].decode('utf-8')
        i = str_end + 1
        self.server_thread_id = struct.unpack('<I', data[i:i+4])
        i += 4
        self.salt = data[i:i+8]
        i += 9
        self.server_capabilities = struct.unpack('<H', data[i:i+2])[0]
        i += 2

        self.server_status = None
        self.auth_plugin_name = ''
        if len(data) > i:
            # Drop server_language and server_charset now.
            # character_set(1) only the lower 8 bits
            # self.server_language = byte2int(data[i:i+1])
            # self.server_charset = charset_by_id(self.server_language).name
            i += 1
            self.server_status = struct.unpack('<H', data[i:i+2])[0]
            i += 2
            self.server_capabilities |= (struct.unpack('<H', data[i:i+2])[0]) << 16
            i += 2

            salt_len = byte2int(data[i:i+1])
            i += 1

            i += 10     # reserverd
            if salt_len:
                rest_salt_len = max(13, salt_len-8)
                self.salt += data[i:i+rest_salt_len-1]
                i += rest_salt_len
            self.auth_plugin_name = data[i:data.find(int2bytes(0), i)].decode('utf-8')


async def connect(*args: Any, **kwargs: Any) -> AsyncConnection:
    conn = AsyncConnection(*args, **kwargs)
    conn._connect()
    await conn._initialize()
    return conn

