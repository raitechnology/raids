#ifndef __rai_raids__ev_redis_cache_h__
#define __rai_raids__ev_redis_cache_h__

#if ! defined( _MSC_VER ) && ! defined( __MINGW32__ )
#include <sys/types.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <netdb.h>
#else
#include <raikv/win.h>
#endif
#include <raikv/ev_net.h>
#include <raikv/ev_tcp.h>
#include <raikv/route_db.h>

extern "C" {
/* factory used by raims (dlsym / built in table) for the ipc transport,
 * a tport with type: redis and connect: host, port: N */
rai::kv::EvConnection *redis_create_connection( rai::kv::EvPoll *p,
                                                rai::kv::RoutePublish *sr,
                                                rai::kv::EvConnectionNotify *n );
}

namespace rai {
namespace ds {

/* The cache end of the redis envelope:  redis commands are published as RESP
 * strings on
 *   <prefix>_db<N>.<session>   commands for db N
 *   <prefix>_all.<session>     commands not tied to a db
 * and the reply is published to the reply subject of the message.  An empty
 * message is a keep alive for <session>.  A session that sends keep alives
 * has its own connection to the redis server, other publishers share the
 * main connection, which does not allow commands that need connection state.
 */

struct RespArg {
  const char * str;
  size_t       len;
};
static const size_t RESP_PARTIAL = 0,           /* need more data */
                    RESP_BAD     = ~(size_t) 0; /* not RESP */
/* length of the first RESP value in buf, arg[] are the bulk strings of the
 * top level array (a command), does not allocate */
size_t resp_frame( const char *buf,  size_t len,  RespArg *arg,
                   size_t max_arg,  size_t &argc ) noexcept;

enum CachePendFlags {
  CACHE_PEND_FORWARD = 0, /* publish reply to the subject, if there is one */
  CACHE_PEND_SWALLOW = 1, /* reply to a command made here (select, auth) */
  CACHE_PEND_READY   = 2  /* last reply of the startup sequence */
};

/* fifo of the replies expected from the redis server, in order */
struct CachePendQueue {
  char   * buf;
  size_t   hd, tl, size;
  uint32_t count;

  CachePendQueue() : buf( 0 ), hd( 0 ), tl( 0 ), size( 0 ), count( 0 ) {}
  bool push( uint8_t flags,  const char *reply,  size_t reply_len ) noexcept;
  bool peek( uint8_t &flags,  const char *&reply,  size_t &reply_len ) noexcept;
  void pop( void ) noexcept;
  void release( void ) noexcept;
};

struct EvRedisCache;
/* a pipelined connection to the redis server */
struct EvRedisPipe : public kv::EvConnection {
  EvRedisCache & cache;
  CachePendQueue pend;
  int            cur_db;   /* db selected at the server, -1 not known */
  bool           is_ready;

  EvRedisPipe( kv::EvPoll &p,  const uint8_t t,  EvRedisCache &c,
               kv::EvConnectionNotify *n )
    : kv::EvConnection( p, t, n ), cache( c ), cur_db( 0 ), is_ready( false ) {}

  /* send a command and remember where the reply goes, false if backpressure */
  bool send_cmd( int db,  const void *msg,  size_t msg_len,
                 const char *reply,  size_t reply_len ) noexcept;
  void send_select( int db,  uint8_t flags ) noexcept;
  void send_auth( void ) noexcept;
  /* false when the connection must be closed */
  bool on_reply( const char *buf,  size_t len ) noexcept;
  void fail_pending( void ) noexcept; /* -ERR cache lost to waiting replies */
  virtual void on_ready( void ) noexcept;
  /* EvSocket */
  virtual void process( void ) noexcept;
  virtual void process_close( void ) noexcept;
};

struct EvRedisCacheConn;
struct CacheSession {
  CacheSession     * next;
  EvRedisCacheConn * conn;    /* null until the first command */
  uint64_t           last_ns; /* last keep alive or command */
  uint32_t           hash;
  uint16_t           len;
  char               name[ 2 ];
};

struct CacheSessionTab {
  CacheSession ** tab;
  uint32_t        size, count;

  CacheSessionTab() : tab( 0 ), size( 0 ), count( 0 ) {}
  CacheSession *find( const char *name,  size_t len,  uint32_t h ) noexcept;
  CacheSession *insert( const char *name,  size_t len,  uint32_t h ) noexcept;
  void remove( CacheSession *s ) noexcept;
  void release( void ) noexcept;
};

/* the connection of one session */
struct EvRedisCacheConn : public EvRedisPipe {
  CacheSession * session;
  bool           quit_sent;

  void * operator new( size_t, void *ptr ) { return ptr; }
  EvRedisCacheConn( kv::EvPoll &p,  const uint8_t t,  EvRedisCache &c )
    : EvRedisPipe( p, t, c, NULL ), session( 0 ), quit_sent( false ) {}
  virtual void release( void ) noexcept;
};

enum CacheCmdClass {
  CACHE_CMD_OK      = 0,
  CACHE_CMD_NEVER   = 1, /* breaks one reply per command, never sent */
  CACHE_CMD_OWN     = 2, /* needs its own connection */
  CACHE_CMD_UNKNOWN = 3, /* not in the command table */
  CACHE_CMD_QUIT    = 4
};

/* the main connection: subscribes the command subjects, owns the sessions,
 * and is the shared pipeline */
struct EvRedisCache : public EvRedisPipe {
  static const uint32_t MAX_DB       = 1024,
                        MAX_ADDR     = 8,
                        DEFAULT_SESSION_TIMEOUT = 100;
  static const size_t   MAX_PREFIX   = 68;

  kv::RoutePublish & sub_route;
  char               prefix[ MAX_PREFIX ];
  size_t             prefix_len;
  uint64_t           db_bits[ MAX_DB / 64 ];
  int                db_first, db_last;
  bool               shared,       /* all publishers use this connection */
                     is_subscribed;
  uint32_t           session_timeout; /* seconds */
  char             * username,
                   * password;
  CacheSessionTab    sessions;
  uint8_t            conn_sock_type;
  uint64_t           sweep_tid;    /* current timer id */
  ::sockaddr_storage addr[ MAX_ADDR ]; /* where the redis server is */
  uint32_t           addr_len[ MAX_ADDR ],
                     addr_count;
  uint64_t           fwd_cnt, reject_cnt, drop_cnt, keepalive_cnt;

  void * operator new( size_t, void *ptr ) { return ptr; }
  EvRedisCache( kv::EvPoll &p,  kv::RoutePublish &sr,
                kv::EvConnectionNotify *n ) noexcept;

  bool serves( int db ) const {
    return db >= 0 && (uint32_t) db < MAX_DB &&
           ( this->db_bits[ db / 64 ] & ( (uint64_t) 1 << ( db % 64 ) ) ) != 0;
  }
  void parse_args( int argc,  const char **argv ) noexcept;
  bool parse_db( const char *s ) noexcept;
  void set_db( int db ) noexcept;
  void do_patterns( bool add ) noexcept;
  void do_pattern( const char *pat,  size_t len,  bool add ) noexcept;
  bool connect_session( CacheSession &s ) noexcept;
  void sweep_sessions( void ) noexcept;
  void publish_reply( const char *reply,  size_t reply_len,  const void *msg,
                      size_t msg_len ) noexcept;
  static CacheCmdClass classify( const RespArg *arg,  size_t argc ) noexcept;

  virtual void on_ready( void ) noexcept;
  /* EvSocket */
  virtual int connect( kv::EvConnectParam &param ) noexcept;
  virtual void set_prefix( const char *pref,  size_t preflen ) noexcept;
  virtual void release( void ) noexcept;
  virtual bool on_msg( kv::EvPublish &pub ) noexcept;
  virtual bool timer_expire( uint64_t tid,  uint64_t eid ) noexcept;
  virtual uint8_t is_psubscribed( const kv::NotifyPattern &pat ) noexcept;
};

}
}
#endif
