#ifndef __rai_raids__redis_envelope_h__
#define __rai_raids__redis_envelope_h__

#include <string.h>
#include <raikv/ev_net.h>
#include <raikv/ev_tcp.h>
#include <raikv/route_db.h>
#include <raids/ev_redis_cache.h>

extern "C" {
/* optional hook used by raims after redis_create_listener():  the route
 * fields of the tport as name, value pairs, and host_id (8 hex chars) */
void redis_listener_param( rai::kv::EvTcpListen *l,  int argc,
                           const char **argv );
}

namespace rai {
namespace ds {

/* The client end of the redis envelope:  the data commands of a redis client
 * are published to a cache on
 *   <prefix>_db<N>.<host>.<client>   (or <prefix>_all.<host>.<client>)
 * with the reply subject
 *   <prefix>_INBOX.<host>.<client>.<seq>
 * and the replies are written to the client in the order of the commands.
 * See ev_redis_cache.h for the other end. */
struct RedisEnvelopeParam {
  int8_t   envelope;      /* forward commands: 1 yes, 0 no, -1 not set, which
                             is yes when there is no kv map to use */
  bool     is_set;        /* parse() was called, the server gave options */
  uint32_t reply_timeout, /* seconds to wait for a reply, 0 is no limit */
           keepalive;     /* seconds between keep alives */
  char     host[ 12 ];    /* host id of this process, 8 hex chars */

  RedisEnvelopeParam() : envelope( -1 ), is_set( false ), reply_timeout( 10 ),
                         keepalive( 30 ) {
    ::memcpy( this->host, "00000000", 9 );
  }
  void parse( int argc,  const char **argv ) noexcept;
  /* whether the clients of a listener on sr forward their commands */
  bool use_envelope( kv::RoutePublish &sr ) const noexcept;
};

enum EnvelopeAction {
  ENV_LOCAL     = 0, /* run the command here (pubsub, quit) */
  ENV_STALL     = 1, /* wait for the pending replies, then run it again */
  ENV_FORWARDED = 2, /* published, reply comes later */
  ENV_REPLIED   = 3  /* answered here */
};

struct EnvelopePending {
  char   * data;     /* a reply that arrived before its turn */
  size_t   len;
  uint64_t sent_ns;
  bool     ready,
           blocking; /* no reply timeout for blocking commands */
};

struct EvRedisService;
struct RedisEnvelope {
  static const int    MAX_DB  = 1024;
  static const size_t MAX_SUB = 96;

  EvRedisService   & svc;
  RedisEnvelopeParam param;
  EnvelopePending  * pend;      /* ring of [ head_seq, next_seq ) */
  size_t             pend_size;
  uint64_t           head_seq, next_seq,
                     ka_tid, rt_tid; /* keep alive, reply timeout timers */
  int                db, first_db;
  bool               multi_db,  /* more than one db was used */
                     started,   /* inbox subscribed, keep alive running */
                     stalled,   /* a local command waits for the replies */
                     reply_timer_on;
  char               session[ 32 ],     /* <host>.<client> */
                     inbox[ MAX_SUB ],  /* <prefix>_INBOX.<session>. */
                     subject[ MAX_SUB ],/* <prefix>_db<N>.<session> */
                     all_subject[ MAX_SUB ]; /* <prefix>_all.<session> */
  size_t             session_len, inbox_len, subject_len, all_subject_len;

  void * operator new( size_t, void *ptr ) { return ptr; }
  RedisEnvelope( EvRedisService &s,  const RedisEnvelopeParam &p ) noexcept;
  static RedisEnvelope *create( EvRedisService &s,
                                const RedisEnvelopeParam &p ) noexcept;
  /* a command of the client, buf is the RESP of one command */
  EnvelopeAction on_command( const char *buf,  size_t len ) noexcept;
  bool is_inbox( const kv::EvPublish &pub ) const noexcept;
  bool is_reserved( const kv::EvPublish &pub ) const noexcept;
  bool is_inbox_pattern( const kv::NotifyPattern &pat ) const noexcept;
  bool on_reply( kv::EvPublish &pub ) noexcept;   /* returns flow */
  /* true if the timer belongs to the envelope, rearm is the result */
  bool timer_expire( uint64_t tid,  uint64_t eid,  bool &rearm ) noexcept;
  void stop( void ) noexcept; /* client is gone, frees this */

  void start( void ) noexcept;
  void set_subject( void ) noexcept;
  void do_inbox( bool add ) noexcept;
  EnvelopeAction forward( const char *buf,  size_t len,  const RespArg *arg,
                          size_t argc ) noexcept;
  EnvelopeAction reply( const char *data,  size_t len ) noexcept;
  bool push_pending( bool blocking ) noexcept;
  /* reply for seq, true if something was written to the client */
  bool complete( uint64_t seq,  const char *data,  size_t len ) noexcept;
  void publish( const char *sub,  size_t sub_len,  const char *rep,
                size_t rep_len,  const void *msg,  size_t msg_len,
                uint32_t &rcnt ) noexcept;
};

}
}
#endif
