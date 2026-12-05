#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdint.h>
#include <raikv/util.h>
#include <raikv/shm_ht.h>
#include <raikv/key_hash.h>
#include <raikv/ev_publish.h>
#include <raikv/pattern_cvt.h>
#include <raimd/md_types.h>
#include <raids/ev_service.h>
#include <raids/redis_envelope.h>

using namespace rai;
using namespace ds;
using namespace kv;

extern "C" {
void
redis_listener_param( EvTcpListen *l,  int argc,  const char **argv )
{
  if ( l != NULL )
    ((EvRedisListen *) l)->env_param.parse( argc, argv );
}
}

static const char err_unavail[]  = "-ERR cache unavailable\r\n",
                  err_timeout[]  = "-ERR cache timeout\r\n",
                  err_unknown[]  = "-ERR unknown\r\n",
                  err_reserved[] = "-ERR channel reserved\r\n",
                  err_index[]    = "-ERR index invalid\r\n",
                  err_noproto[]  = "-NOPROTO unsupported protocol version\r\n",
                  err_nomem[]    = "-ERR out of memory\r\n",
                  ok_reply[]     = "+OK\r\n",
                  quit_cmd[]     = "*1\r\n$4\r\nQUIT\r\n",
                  hello_reply[]  =
  "*14\r\n$6\r\nserver\r\n$5\r\nredis\r\n$7\r\nversion\r\n$5\r\n7.0.0\r\n"
  "$5\r\nproto\r\n:2\r\n$2\r\nid\r\n:1\r\n$4\r\nmode\r\n$10\r\nstandalone\r\n"
  "$4\r\nrole\r\n$6\r\nmaster\r\n$7\r\nmodules\r\n*0\r\n";

static bool
is_true( const char *v ) noexcept
{
  return v[ 0 ] == 't' || v[ 0 ] == 'T' || v[ 0 ] == 'y' || v[ 0 ] == 'Y' ||
         v[ 0 ] == '1';
}

bool
RedisEnvelopeParam::use_envelope( RoutePublish &sr ) const noexcept
{
  if ( this->envelope >= 0 )
    return this->envelope != 0;
  /* not configured:  without a kv map (the server made an empty read only
   * one) the data commands can only work through a cache */
  return this->is_set &&
         ( sr.map == NULL || sr.map->hdr.ht_read_only != 0 );
}

void
RedisEnvelopeParam::parse( int argc,  const char **argv ) noexcept
{
  this->is_set = true;
  for ( int i = 0; i + 1 < argc; i += 2 ) {
    const char * k = argv[ i ],
               * v = argv[ i + 1 ];
    if ( k == NULL || v == NULL )
      continue;
    if ( ::strcmp( k, "envelope" ) == 0 )
      this->envelope = ( is_true( v ) ? 1 : 0 );
    else if ( ::strcmp( k, "reply_timeout" ) == 0 ) {
      int secs = ::atoi( v );
      if ( secs >= 0 )
        this->reply_timeout = (uint32_t) secs;
    }
    else if ( ::strcmp( k, "keepalive" ) == 0 ) {
      int secs = ::atoi( v );
      if ( secs > 0 )
        this->keepalive = (uint32_t) secs;
    }
    else if ( ::strcmp( k, "host_id" ) == 0 ) {
      size_t len = ::strlen( v );
      if ( len > 0 && len < sizeof( this->host ) ) {
        bool ok = true; /* it is a subject token */
        for ( size_t j = 0; j < len; j++ )
          if ( v[ j ] == '.' || v[ j ] == '*' || v[ j ] == '>' || v[ j ] <= ' ' )
            ok = false;
        if ( ok )
          ::memcpy( this->host, v, len + 1 );
      }
    }
  }
}

/* compare a command name to an upper case string */
static bool
cmd_eq( const RespArg &a,  const char *s ) noexcept
{
  size_t i;
  for ( i = 0; i < a.len; i++ ) {
    char c = a.str[ i ];
    if ( c >= 'a' && c <= 'z' )
      c -= 'a' - 'A';
    if ( s[ i ] == '\0' || c != s[ i ] )
      return false;
  }
  return s[ i ] == '\0';
}

static bool
cmd_in( const RespArg &a,  const char **list ) noexcept
{
  for ( ; *list != NULL; list++ )
    if ( cmd_eq( a, *list ) )
      return true;
  return false;
}

static bool
is_blocking( const RespArg *arg,  size_t argc ) noexcept
{
  static const char * blk[] = {
    "BLPOP", "BRPOP", "BRPOPLPUSH", "BLMOVE", "BLMPOP", "BZPOPMIN",
    "BZPOPMAX", "BZMPOP", "WAIT", "WAITAOF", NULL };
  if ( cmd_in( arg[ 0 ], blk ) )
    return true;
  if ( cmd_eq( arg[ 0 ], "XREAD" ) || cmd_eq( arg[ 0 ], "XREADGROUP" ) ) {
    for ( size_t i = 1; i < argc; i++ )
      if ( cmd_eq( arg[ i ], "BLOCK" ) )
        return true;
  }
  return false;
}

RedisEnvelope::RedisEnvelope( EvRedisService &s,
                              const RedisEnvelopeParam &p ) noexcept
  : svc( s ), param( p ), pend( 0 ), pend_size( 0 ), head_seq( 1 ),
    next_seq( 1 ), ka_tid( s.timer_id ^ ( (uint64_t) 1 << 48 ) ),
    rt_tid( s.timer_id ^ ( (uint64_t) 1 << 49 ) ), db( 0 ), first_db( -1 ),
    multi_db( false ), started( false ), stalled( false ),
    reply_timer_on( false ), session_len( 0 ), inbox_len( 0 ),
    subject_len( 0 ), all_subject_len( 0 )
{
  /* the client part has to be different for every connection this process
   * ever accepts, also after a restart */
  uint64_t id = current_realtime_ns() + s.timer_id;
  this->session_len = (size_t)
    ::snprintf( this->session, sizeof( this->session ), "%s.%016llx",
                this->param.host, (unsigned long long) id );
}

RedisEnvelope *
RedisEnvelope::create( EvRedisService &s,
                       const RedisEnvelopeParam &p ) noexcept
{
  void * m = ::malloc( sizeof( RedisEnvelope ) );
  if ( m == NULL )
    return NULL;
  return new ( m ) RedisEnvelope( s, p );
}

void
RedisEnvelope::set_subject( void ) noexcept
{
  this->subject_len = (size_t)
    ::snprintf( this->subject, sizeof( this->subject ), "%.*s_db%d.%s",
                (int) this->svc.prefix_len, this->svc.prefix, this->db,
                this->session );
}

void
RedisEnvelope::do_inbox( bool add ) noexcept
{
  char       pat[ MAX_SUB + 4 ];
  PatternCvt cvt;
  size_t     len = this->inbox_len;
  ::memcpy( pat, this->inbox, len );
  pat[ len++ ] = '*';
  pat[ len ]   = '\0';
  if ( cvt.convert_glob( pat, len ) != 0 )
    return;
  uint32_t h = kv_crc_c( pat, cvt.prefixlen,
                         this->svc.sub_route.prefix_seed( cvt.prefixlen ) );
  NotifyPattern npat( cvt, pat, len, h, false, 'R', this->svc );
  if ( add )
    this->svc.sub_route.add_pat( npat );
  else
    this->svc.sub_route.del_pat( npat );
}

void
RedisEnvelope::publish( const char *sub,  size_t sub_len,  const char *rep,
                        size_t rep_len,  const void *msg,  size_t msg_len,
                        uint32_t &rcnt ) noexcept
{
  EvPublish pub( sub, sub_len, rep, rep_len, msg, msg_len,
                 this->svc.sub_route, this->svc, kv_crc_c( sub, sub_len, 0 ),
                 MD_STRING );
  rcnt = 0;
  this->svc.sub_route.forward_with_cnt( pub, rcnt );
}

void
RedisEnvelope::start( void ) noexcept
{
  uint32_t rcnt;
  this->inbox_len = (size_t)
    ::snprintf( this->inbox, sizeof( this->inbox ), "%.*s_INBOX.%s.",
                (int) this->svc.prefix_len, this->svc.prefix, this->session );
  this->all_subject_len = (size_t)
    ::snprintf( this->all_subject, sizeof( this->all_subject ), "%.*s_all.%s",
                (int) this->svc.prefix_len, this->svc.prefix, this->session );
  this->set_subject();
  this->do_inbox( true );
  this->started = true;
  /* the keep alive tells the cache that this is a session */
  this->publish( this->subject, this->subject_len, NULL, 0, NULL, 0, rcnt );
  this->svc.poll.timer.add_timer_seconds( this->svc.fd, this->param.keepalive,
                                          this->ka_tid, 0 );
}

bool
RedisEnvelope::push_pending( bool blocking ) noexcept
{
  if ( this->next_seq - this->head_seq == this->pend_size ) {
    size_t new_size = ( this->pend_size == 0 ? 16 : this->pend_size * 2 );
    EnvelopePending * p =
      (EnvelopePending *) ::malloc( sizeof( p[ 0 ] ) * new_size );
    if ( p == NULL )
      return false;
    for ( uint64_t seq = this->head_seq; seq != this->next_seq; seq++ )
      p[ seq & ( new_size - 1 ) ] = this->pend[ seq & ( this->pend_size - 1 ) ];
    if ( this->pend != NULL )
      ::free( this->pend );
    this->pend      = p;
    this->pend_size = new_size;
  }
  EnvelopePending & e = this->pend[ this->next_seq & ( this->pend_size - 1 ) ];
  e.data     = NULL;
  e.len      = 0;
  e.sent_ns  = current_monotonic_time_ns();
  e.ready    = false;
  e.blocking = blocking;
  this->next_seq++;
  return true;
}

bool
RedisEnvelope::complete( uint64_t seq,  const char *data,  size_t len ) noexcept
{
  if ( seq < this->head_seq || seq >= this->next_seq )
    return false; /* too late, or not mine */
  size_t mask = this->pend_size - 1;
  EnvelopePending & e = this->pend[ seq & mask ];
  if ( seq != this->head_seq ) { /* hold it until the ones before arrive */
    if ( ! e.ready ) {
      e.data = (char *) ::malloc( len == 0 ? 1 : len );
      if ( e.data != NULL ) {
        ::memcpy( e.data, data, len );
        e.len   = len;
        e.ready = true;
      }
    }
    return false;
  }
  if ( e.ready ) { /* head was held, should not happen */
    if ( e.data != NULL )
      ::free( e.data );
    e.data = NULL;
  }
  this->svc.append( data, len );
  this->svc.msgs_sent++;
  this->head_seq++;
  while ( this->head_seq != this->next_seq ) {
    EnvelopePending & n = this->pend[ this->head_seq & mask ];
    if ( ! n.ready )
      break;
    this->svc.append( n.data, n.len );
    this->svc.msgs_sent++;
    ::free( n.data );
    n.data  = NULL;
    n.ready = false;
    this->head_seq++;
  }
  if ( this->head_seq == this->next_seq && this->stalled ) {
    this->stalled = false;
    this->svc.idle_push( EV_PROCESS );
  }
  return true;
}

EnvelopeAction
RedisEnvelope::reply( const char *data,  size_t len ) noexcept
{
  this->svc.append( data, len );
  this->svc.msgs_sent++;
  return ENV_REPLIED;
}

EnvelopeAction
RedisEnvelope::forward( const char *buf,  size_t len,  const RespArg *arg,
                        size_t argc ) noexcept
{
  /* commands that are not about one db */
  static const char * all_cmd[] = {
    "FLUSHALL", "SWAPDB", "SCRIPT", "FUNCTION", "INFO", "CONFIG", "SAVE",
    "BGSAVE", "BGREWRITEAOF", "LASTSAVE", "TIME", "COMMAND", "SLOWLOG",
    "ACL", "LATENCY", NULL };
  char     rep[ MAX_SUB + 24 ];
  size_t   rep_len;
  uint32_t rcnt = 0;
  bool     all  = cmd_in( arg[ 0 ], all_cmd );

  if ( ! this->started )
    this->start();
  if ( ! all ) {
    if ( this->first_db < 0 )
      this->first_db = this->db;
    else if ( this->db != this->first_db )
      this->multi_db = true;
  }
  uint64_t seq = this->next_seq;
  if ( ! this->push_pending( is_blocking( arg, argc ) ) ) {
    if ( this->head_seq != this->next_seq ) {
      this->stalled = true;
      return ENV_STALL;
    }
    return this->reply( err_nomem, sizeof( err_nomem ) - 1 );
  }
  ::memcpy( rep, this->inbox, this->inbox_len );
  rep_len = this->inbox_len + (size_t)
    ::snprintf( &rep[ this->inbox_len ], 24, "%llu", (unsigned long long) seq );
  if ( all )
    this->publish( this->all_subject, this->all_subject_len, rep, rep_len,
                   buf, len, rcnt );
  else
    this->publish( this->subject, this->subject_len, rep, rep_len, buf, len,
                   rcnt );
  if ( rcnt == 0 ) /* nobody is subscribed, it was not sent */
    this->complete( seq, err_unavail, sizeof( err_unavail ) - 1 );
  else if ( ! this->reply_timer_on && this->param.reply_timeout > 0 ) {
    this->reply_timer_on = true;
    this->svc.poll.timer.add_timer_seconds( this->svc.fd, 1, this->rt_tid, 0 );
  }
  return ENV_FORWARDED;
}

EnvelopeAction
RedisEnvelope::on_command( const char *buf,  size_t len ) noexcept
{
  static const size_t MAX_ARG = 64;
  static const char * never[] = { "MONITOR", "SSUBSCRIBE", "SUNSUBSCRIBE",
                                  "SYNC", "PSYNC", NULL },
                    * names[] = { "SUBSCRIBE", "PSUBSCRIBE", "PUBLISH", NULL },
                    * local[] = { "UNSUBSCRIBE", "PUNSUBSCRIBE", "PUBSUB",
                                  "QUIT", NULL };
  RespArg arg[ MAX_ARG ];
  size_t  argc    = 0;
  bool    pending = ( this->head_seq != this->next_seq ),
          is_resp = ( buf[ 0 ] == '*' &&
                      resp_frame( buf, len, arg, MAX_ARG, argc ) == len &&
                      argc > 0 );
  int     kind = 0; /* 0 forward, otherwise answered or run here */

  if ( ! is_resp )
    kind = 1;
  else if ( cmd_in( arg[ 0 ], never ) )
    kind = 1;
  else if ( cmd_eq( arg[ 0 ], "SELECT" ) )
    kind = 2;
  else if ( cmd_eq( arg[ 0 ], "AUTH" ) )
    kind = 3;
  else if ( cmd_eq( arg[ 0 ], "HELLO" ) )
    kind = 4;
  else if ( cmd_in( arg[ 0 ], names ) )
    kind = 5;
  else if ( cmd_in( arg[ 0 ], local ) )
    kind = 6;
  else if ( argc > 1 && cmd_eq( arg[ 0 ], "DEBUG" ) &&
            cmd_eq( arg[ 1 ], "CONNECTION" ) ) /* about this connection */
    kind = 6;

  if ( kind == 0 )
    return this->forward( buf, len, arg, argc );
  /* the reply of a command answered here has to come after the replies
   * that are still on the way */
  if ( pending ) {
    this->stalled = true;
    return ENV_STALL;
  }
  switch ( kind ) {
    default:
    case 1:
      return this->reply( err_unknown, sizeof( err_unknown ) - 1 );
    case 2: { /* select only changes the subject, the cache may not serve it */
      int    n = 0;
      size_t i = 0;
      if ( argc == 2 && arg[ 1 ].len > 0 && arg[ 1 ].len < 6 ) {
        for ( ; i < arg[ 1 ].len; i++ ) {
          if ( arg[ 1 ].str[ i ] < '0' || arg[ 1 ].str[ i ] > '9' )
            break;
          n = n * 10 + ( arg[ 1 ].str[ i ] - '0' );
        }
      }
      if ( argc != 2 || i == 0 || i != arg[ 1 ].len || n >= MAX_DB )
        return this->reply( err_index, sizeof( err_index ) - 1 );
      this->db = n;
      if ( this->started )
        this->set_subject();
      return this->reply( ok_reply, sizeof( ok_reply ) - 1 );
    }
    case 3:
      return this->reply( ok_reply, sizeof( ok_reply ) - 1 );
    case 4:
      if ( argc == 1 || cmd_eq( arg[ 1 ], "2" ) )
        return this->reply( hello_reply, sizeof( hello_reply ) - 1 );
      return this->reply( err_noproto, sizeof( err_noproto ) - 1 );
    case 5: { /* names that start with _ are not for redis clients */
      size_t cnt = ( cmd_eq( arg[ 0 ], "PUBLISH" ) && argc > 2 ? 2 : argc );
      for ( size_t i = 1; i < cnt; i++ )
        if ( arg[ i ].len > 0 && arg[ i ].str[ 0 ] == '_' )
          return this->reply( err_reserved, sizeof( err_reserved ) - 1 );
      return ENV_LOCAL;
    }
    case 6:
      return ENV_LOCAL;
  }
}

bool
RedisEnvelope::is_inbox( const EvPublish &pub ) const noexcept
{
  return this->started && pub.subject_len > this->inbox_len &&
         ::memcmp( pub.subject, this->inbox, this->inbox_len ) == 0;
}

bool
RedisEnvelope::is_reserved( const EvPublish &pub ) const noexcept
{
  size_t preflen = this->svc.prefix_len;
  return pub.subject_len > preflen && pub.subject[ preflen ] == '_' &&
         ::memcmp( pub.subject, this->svc.prefix, preflen ) == 0;
}

bool
RedisEnvelope::is_inbox_pattern( const NotifyPattern &pat ) const noexcept
{
  return this->started && pat.pattern_len == this->inbox_len + 1 &&
         pat.pattern[ this->inbox_len ] == '*' &&
         ::memcmp( pat.pattern, this->inbox, this->inbox_len ) == 0;
}

bool
RedisEnvelope::on_reply( EvPublish &pub ) noexcept
{
  const char * s   = &pub.subject[ this->inbox_len ],
             * e   = &pub.subject[ pub.subject_len ];
  uint64_t     seq = 0;
  if ( e - s > 19 )
    return true;
  for ( ; s < e; s++ ) {
    if ( *s < '0' || *s > '9' )
      return true;
    seq = seq * 10 + (uint64_t) ( *s - '0' );
  }
  if ( this->complete( seq, (const char *) pub.msg, pub.msg_len ) )
    return this->svc.idle_push_write();
  return true;
}

bool
RedisEnvelope::timer_expire( uint64_t tid,  uint64_t,  bool &rearm ) noexcept
{
  uint32_t rcnt;
  if ( tid == this->ka_tid ) {
    rearm = this->started;
    if ( this->started ) {
      if ( this->multi_db )
        this->publish( this->all_subject, this->all_subject_len, NULL, 0,
                       NULL, 0, rcnt );
      else
        this->publish( this->subject, this->subject_len, NULL, 0, NULL, 0,
                       rcnt );
    }
    return true;
  }
  if ( tid == this->rt_tid ) {
    uint64_t now   = current_monotonic_time_ns(),
             tmo   = (uint64_t) this->param.reply_timeout * 1000000000ULL;
    bool     wrote = false;
    size_t   scan  = 0;
    for ( uint64_t seq = this->head_seq;
          seq < this->next_seq && scan < 4096; seq++, scan++ ) {
      if ( seq < this->head_seq ) { /* complete moved the head past seq */
        seq = this->head_seq - 1;
        continue;
      }
      EnvelopePending & e = this->pend[ seq & ( this->pend_size - 1 ) ];
      if ( ! e.ready && ! e.blocking && now - e.sent_ns > tmo )
        wrote |= this->complete( seq, err_timeout, sizeof( err_timeout ) - 1 );
    }
    if ( wrote )
      this->svc.idle_push_write();
    rearm = ( this->head_seq != this->next_seq );
    if ( ! rearm )
      this->reply_timer_on = false;
    return true;
  }
  return false;
}

void
RedisEnvelope::stop( void ) noexcept
{
  if ( this->started ) {
    uint32_t rcnt;
    this->started = false;
    /* closes the connection of this session at the cache */
    this->publish( this->subject, this->subject_len, NULL, 0, quit_cmd,
                   sizeof( quit_cmd ) - 1, rcnt );
    this->do_inbox( false );
    this->svc.poll.timer.remove_timer( this->svc.fd, this->ka_tid, 0 );
  }
  if ( this->reply_timer_on ) {
    this->reply_timer_on = false;
    this->svc.poll.timer.remove_timer( this->svc.fd, this->rt_tid, 0 );
  }
  if ( this->pend != NULL ) {
    for ( uint64_t seq = this->head_seq; seq != this->next_seq; seq++ ) {
      EnvelopePending & e = this->pend[ seq & ( this->pend_size - 1 ) ];
      if ( e.ready && e.data != NULL )
        ::free( e.data );
    }
    ::free( this->pend );
    this->pend = NULL;
  }
  ::free( this );
}
