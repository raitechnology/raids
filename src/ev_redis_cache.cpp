#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdint.h>
#if ! defined( _MSC_VER ) && ! defined( __MINGW32__ )
#include <sys/types.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <netdb.h>
#else
#include <raikv/win.h>
#endif
#include <raikv/util.h>
#include <raikv/key_hash.h>
#include <raikv/ev_publish.h>
#include <raikv/pattern_cvt.h>
#include <raimd/md_types.h>
#include <raids/ev_redis_cache.h>
#include <raids/redis_cmd.h>

using namespace rai;
using namespace ds;
using namespace kv;

extern "C" {
EvConnection *
redis_create_connection( EvPoll *p,  RoutePublish *sr,
                         EvConnectionNotify *n )
{
  void * m = aligned_malloc( sizeof( EvRedisCache ) );
  if ( m == NULL )
    return NULL;
  return new ( m ) EvRedisCache( *p, *sr, n );
}
}

static const char err_lost[]    = "-ERR cache lost\r\n",
                  err_unavail[] = "-ERR cache unavailable\r\n",
                  err_shared[]  = "-ERR unsupported on shared connection\r\n",
                  err_unknown[] = "-ERR unknown\r\n",
                  err_proto[]   = "-ERR Protocol error\r\n",
                  ok_reply[]    = "+OK\r\n";

static bool
parse_int( const char *s,  const char *e,  int64_t &val ) noexcept
{
  bool    neg = false;
  int64_t n   = 0;
  if ( s < e && *s == '-' ) {
    neg = true;
    s++;
  }
  if ( s == e || e - s > 18 )
    return false;
  for ( ; s < e; s++ ) {
    if ( *s < '0' || *s > '9' )
      return false;
    n = n * 10 + ( *s - '0' );
  }
  val = ( neg ? -n : n );
  return true;
}

size_t
rai::ds::resp_frame( const char *buf,  size_t len,  RespArg *arg,
                     size_t max_arg,  size_t &argc ) noexcept
{
  static const int MAX_DEPTH = 32;
  int64_t stack[ MAX_DEPTH ], n;
  int     top = 0;
  size_t  off = 0;

  argc = 0;
  stack[ 0 ] = 1;
  while ( top >= 0 ) {
    if ( stack[ top ] == 0 ) {
      top--;
      continue;
    }
    stack[ top ]--;
    if ( off >= len )
      return RESP_PARTIAL;
    const char * line = &buf[ off + 1 ],
               * eol  = (const char *) ::memchr( line, '\n', len - ( off + 1 ) );
    if ( eol == NULL )
      return RESP_PARTIAL;
    if ( eol == line || eol[ -1 ] != '\r' )
      return RESP_BAD;
    size_t next = (size_t) ( ( eol + 1 ) - buf );
    switch ( buf[ off ] ) {
      case '+': case '-': case ':':
        off = next;
        break;
      case '$':
        if ( ! parse_int( line, eol - 1, n ) )
          return RESP_BAD;
        if ( n < 0 ) { /* null */
          off = next;
          break;
        }
        if ( (uint64_t) ( len - next ) < (uint64_t) n + 2 )
          return RESP_PARTIAL;
        if ( buf[ next + n ] != '\r' || buf[ next + n + 1 ] != '\n' )
          return RESP_BAD;
        if ( top == 1 && argc < max_arg ) {
          arg[ argc ].str = &buf[ next ];
          arg[ argc ].len = (size_t) n;
          argc++;
        }
        off = next + (size_t) n + 2;
        break;
      case '*':
        if ( ! parse_int( line, eol - 1, n ) )
          return RESP_BAD;
        off = next;
        if ( n > 0 ) {
          if ( ++top == MAX_DEPTH )
            return RESP_BAD;
          stack[ top ] = n;
        }
        break;
      default:
        return RESP_BAD;
    }
  }
  return off;
}

bool
CachePendQueue::push( uint8_t flags,  const char *reply,
                      size_t reply_len ) noexcept
{
  size_t need = 3 + reply_len;
  if ( this->tl + need > this->size ) {
    if ( this->hd > 0 ) {
      ::memmove( this->buf, &this->buf[ this->hd ], this->tl - this->hd );
      this->tl -= this->hd;
      this->hd  = 0;
    }
    if ( this->tl + need > this->size ) {
      size_t sz = ( this->size == 0 ? 256 : this->size * 2 );
      while ( this->tl + need > sz )
        sz *= 2;
      void * p = ::realloc( this->buf, sz );
      if ( p == NULL )
        return false;
      this->buf  = (char *) p;
      this->size = sz;
    }
  }
  char * e = &this->buf[ this->tl ];
  e[ 0 ] = (char) (uint8_t) ( reply_len & 0xff );
  e[ 1 ] = (char) (uint8_t) ( ( reply_len >> 8 ) & 0xff );
  e[ 2 ] = (char) flags;
  if ( reply_len > 0 )
    ::memcpy( &e[ 3 ], reply, reply_len );
  this->tl += need;
  this->count++;
  return true;
}

bool
CachePendQueue::peek( uint8_t &flags,  const char *&reply,
                      size_t &reply_len ) noexcept
{
  if ( this->count == 0 )
    return false;
  const char * e = &this->buf[ this->hd ];
  reply_len = (size_t) (uint8_t) e[ 0 ] | ( (size_t) (uint8_t) e[ 1 ] << 8 );
  flags     = (uint8_t) e[ 2 ];
  reply     = &e[ 3 ];
  return true;
}

void
CachePendQueue::pop( void ) noexcept
{
  if ( this->count == 0 )
    return;
  const char * e = &this->buf[ this->hd ];
  size_t reply_len = (size_t) (uint8_t) e[ 0 ] | ( (size_t) (uint8_t) e[ 1 ] << 8 );
  this->hd += 3 + reply_len;
  if ( --this->count == 0 )
    this->hd = this->tl = 0;
}

void
CachePendQueue::release( void ) noexcept
{
  if ( this->buf != NULL )
    ::free( this->buf );
  this->buf   = NULL;
  this->hd    = this->tl = this->size = 0;
  this->count = 0;
}

namespace {
/* the reply subject lives in the pend queue, which can move when a publish
 * causes another command to be queued, copy it before publishing */
struct ReplyCopy {
  char   tmp[ 256 ];
  char * str;
  size_t len;
  ReplyCopy( const char *reply,  size_t reply_len ) : str( 0 ), len( 0 ) {
    if ( reply_len == 0 )
      return;
    this->str = ( reply_len <= sizeof( this->tmp ) ? this->tmp :
                  (char *) ::malloc( reply_len ) );
    if ( this->str != NULL ) {
      ::memcpy( this->str, reply, reply_len );
      this->len = reply_len;
    }
  }
  ~ReplyCopy() {
    if ( this->str != NULL && this->str != this->tmp )
      ::free( this->str );
  }
};
}

static void
append_bulk( StreamBuf &strm,  const char *s,  size_t len ) noexcept
{
  char hdr[ 32 ];
  int  n = ::snprintf( hdr, sizeof( hdr ), "$%u\r\n", (uint32_t) len );
  strm.append( hdr, (size_t) n );
  strm.append( s, len );
  strm.append( "\r\n", 2 );
}

template <size_t N>
static inline void
append_lit( StreamBuf &strm,  const char (&lit)[ N ] ) noexcept
{
  strm.append( lit, N - 1 );
}

void
EvRedisPipe::send_select( int db,  uint8_t flags ) noexcept
{
  char num[ 16 ];
  int  n = ::snprintf( num, sizeof( num ), "%d", db );
  if ( ! this->pend.push( flags, NULL, 0 ) )
    return;
  append_lit( *this, "*2\r\n$6\r\nSELECT\r\n" );
  append_bulk( *this, num, (size_t) n );
  this->cur_db = db;
}

void
EvRedisPipe::send_auth( void ) noexcept
{
  EvRedisCache & c = this->cache;
  if ( c.password == NULL )
    return;
  if ( ! this->pend.push( CACHE_PEND_SWALLOW, NULL, 0 ) )
    return;
  if ( c.username != NULL ) {
    append_lit( *this, "*3\r\n$4\r\nAUTH\r\n" );
    append_bulk( *this, c.username, ::strlen( c.username ) );
  }
  else {
    append_lit( *this, "*2\r\n$4\r\nAUTH\r\n" );
  }
  append_bulk( *this, c.password, ::strlen( c.password ) );
}

bool
EvRedisPipe::send_cmd( int db,  const void *msg,  size_t msg_len,
                       const char *reply,  size_t reply_len ) noexcept
{
  if ( db >= 0 && db != this->cur_db )
    this->send_select( db, CACHE_PEND_SWALLOW );
  if ( ! this->pend.push( CACHE_PEND_FORWARD, reply, reply_len ) )
    return true;
  this->append( msg, msg_len );
  return this->idle_push_write();
}

bool
EvRedisPipe::on_reply( const char *buf,  size_t len ) noexcept
{
  uint8_t      flags;
  const char * reply;
  size_t       reply_len;

  if ( ! this->pend.peek( flags, reply, reply_len ) ) {
    ::fprintf( stderr, "redis cache: reply without a request, closing\n" );
    return false;
  }
  if ( flags == CACHE_PEND_FORWARD ) {
    ReplyCopy r( reply, reply_len );
    this->pend.pop();
    if ( r.len > 0 )
      this->cache.publish_reply( r.str, r.len, buf, len );
    return true;
  }
  this->pend.pop();
  if ( buf[ 0 ] == '-' ) {
    size_t n = len;
    while ( n > 0 && ( buf[ n - 1 ] == '\r' || buf[ n - 1 ] == '\n' ) )
      n--;
    ::fprintf( stderr, "redis cache: server refused select or auth: %.*s\n",
               (int) n, buf );
    return false;
  }
  if ( flags == CACHE_PEND_READY )
    this->on_ready();
  return true;
}

void
EvRedisPipe::on_ready( void ) noexcept
{
  this->is_ready = true;
}

void
EvRedisPipe::fail_pending( void ) noexcept
{
  uint8_t      flags;
  const char * reply;
  size_t       reply_len;

  while ( this->pend.peek( flags, reply, reply_len ) ) {
    if ( flags == CACHE_PEND_FORWARD && reply_len > 0 ) {
      ReplyCopy r( reply, reply_len );
      this->pend.pop();
      if ( r.len > 0 )
        this->cache.publish_reply( r.str, r.len, err_lost,
                                   sizeof( err_lost ) - 1 );
    }
    else {
      this->pend.pop();
    }
  }
}

void
EvRedisPipe::process( void ) noexcept
{
  for (;;) {
    size_t buflen = this->len - this->off, argc;
    if ( buflen == 0 )
      break;
    const char * buf = &this->recv[ this->off ];
    size_t       n   = resp_frame( buf, buflen, NULL, 0, argc );
    if ( n == RESP_PARTIAL )
      break;
    if ( n == RESP_BAD ) {
      ::fprintf( stderr, "redis cache: bad reply from server, closing\n" );
      this->popall();
      this->push( EV_CLOSE );
      return;
    }
    if ( ! this->on_reply( buf, n ) ) {
      this->popall();
      this->push( EV_CLOSE );
      return;
    }
    this->off += (uint32_t) n;
  }
  this->pop( EV_PROCESS );
  this->push_write();
}

void
EvRedisPipe::process_close( void ) noexcept
{
  this->EvSocket::process_close();
}

CacheSession *
CacheSessionTab::find( const char *name,  size_t len,  uint32_t h ) noexcept
{
  if ( this->size == 0 )
    return NULL;
  for ( CacheSession *s = this->tab[ h & ( this->size - 1 ) ]; s != NULL;
        s = s->next ) {
    if ( s->hash == h && s->len == len && ::memcmp( s->name, name, len ) == 0 )
      return s;
  }
  return NULL;
}

CacheSession *
CacheSessionTab::insert( const char *name,  size_t len,  uint32_t h ) noexcept
{
  if ( this->count >= this->size ) {
    uint32_t        new_size = ( this->size == 0 ? 64 : this->size * 2 );
    CacheSession ** new_tab  =
      (CacheSession **) ::calloc( new_size, sizeof( new_tab[ 0 ] ) );
    if ( new_tab == NULL )
      return NULL;
    for ( uint32_t i = 0; i < this->size; i++ ) {
      CacheSession * next;
      for ( CacheSession *s = this->tab[ i ]; s != NULL; s = next ) {
        next = s->next;
        s->next = new_tab[ s->hash & ( new_size - 1 ) ];
        new_tab[ s->hash & ( new_size - 1 ) ] = s;
      }
    }
    if ( this->tab != NULL )
      ::free( this->tab );
    this->tab  = new_tab;
    this->size = new_size;
  }
  CacheSession * s = (CacheSession *) ::malloc( sizeof( CacheSession ) + len );
  if ( s == NULL )
    return NULL;
  s->conn    = NULL;
  s->last_ns = 0;
  s->hash    = h;
  s->len     = (uint16_t) len;
  ::memcpy( s->name, name, len );
  s->name[ len ] = '\0';
  s->next = this->tab[ h & ( this->size - 1 ) ];
  this->tab[ h & ( this->size - 1 ) ] = s;
  this->count++;
  return s;
}

void
CacheSessionTab::remove( CacheSession *s ) noexcept
{
  if ( this->size == 0 )
    return;
  for ( CacheSession **p = &this->tab[ s->hash & ( this->size - 1 ) ];
        *p != NULL; p = &(*p)->next ) {
    if ( *p == s ) {
      *p = s->next;
      ::free( s );
      this->count--;
      return;
    }
  }
}

void
CacheSessionTab::release( void ) noexcept
{
  for ( uint32_t i = 0; i < this->size; i++ ) {
    CacheSession * next;
    for ( CacheSession *s = this->tab[ i ]; s != NULL; s = next ) {
      next = s->next;
      ::free( s );
    }
  }
  if ( this->tab != NULL )
    ::free( this->tab );
  this->tab   = NULL;
  this->size  = 0;
  this->count = 0;
}

void
EvRedisCacheConn::release( void ) noexcept
{
  this->fail_pending();
  if ( this->session != NULL ) {
    CacheSession * s = this->session;
    this->session = NULL;
    s->conn = NULL;
    /* after a quit the session is over, otherwise the next command of the
     * session connects again */
    if ( this->quit_sent )
      this->cache.sessions.remove( s );
  }
  this->pend.release();
  this->EvConnection::release_buffers();
  this->poll.push_free_list( this );
}

EvRedisCache::EvRedisCache( EvPoll &p,  RoutePublish &sr,
                            EvConnectionNotify *n ) noexcept
  : EvRedisPipe( p, p.register_type( "redis_cache" ), *this, n ),
    sub_route( sr ), prefix_len( 0 ), db_first( 0 ), db_last( 0 ),
    shared( false ), is_subscribed( false ),
    session_timeout( DEFAULT_SESSION_TIMEOUT ), username( 0 ), password( 0 ),
    conn_sock_type( p.register_type( "redis_cache_conn" ) ), sweep_tid( 0 ),
    addr_count( 0 ), fwd_cnt( 0 ), reject_cnt( 0 ), drop_cnt( 0 ),
    keepalive_cnt( 0 )
{
  this->prefix[ 0 ] = '\0';
  ::memset( this->db_bits, 0, sizeof( this->db_bits ) );
  this->set_db( 0 );
}

void
EvRedisCache::set_db( int db ) noexcept
{
  bool empty = true;
  for ( size_t i = 0; i < sizeof( this->db_bits ) / sizeof( this->db_bits[ 0 ] ); i++ )
    if ( this->db_bits[ i ] != 0 )
      empty = false;
  this->db_bits[ db / 64 ] |= (uint64_t) 1 << ( db % 64 );
  if ( empty || db < this->db_first )
    this->db_first = db;
  if ( empty || db > this->db_last )
    this->db_last = db;
}

/* db: N | N-M | list of these separated by commas */
bool
EvRedisCache::parse_db( const char *s ) noexcept
{
  ::memset( this->db_bits, 0, sizeof( this->db_bits ) );
  for (;;) {
    char * e;
    long   lo = ::strtol( s, &e, 10 ), hi;
    if ( e == s || lo < 0 || lo >= (long) MAX_DB )
      break;
    hi = lo;
    if ( *e == '-' ) {
      s  = e + 1;
      hi = ::strtol( s, &e, 10 );
      if ( e == s || hi < lo || hi >= (long) MAX_DB )
        break;
    }
    for ( long i = lo; i <= hi; i++ )
      this->set_db( (int) i );
    while ( *e == ' ' )
      e++;
    if ( *e == '\0' )
      return true;
    if ( *e != ',' )
      break;
    s = e + 1;
  }
  ::memset( this->db_bits, 0, sizeof( this->db_bits ) );
  this->set_db( 0 );
  return false;
}

static bool
is_true( const char *v ) noexcept
{
  return v[ 0 ] == 't' || v[ 0 ] == 'T' || v[ 0 ] == 'y' || v[ 0 ] == 'Y' ||
         v[ 0 ] == '1';
}

static void
set_str( char *&str,  const char *v ) noexcept
{
  if ( str != NULL )
    ::free( str );
  str = NULL;
  if ( v != NULL && v[ 0 ] != '\0' ) {
    size_t len = ::strlen( v ) + 1;
    str = (char *) ::malloc( len );
    if ( str != NULL )
      ::memcpy( str, v, len );
  }
}

void
EvRedisCache::parse_args( int argc,  const char **argv ) noexcept
{
  this->shared          = false;
  this->session_timeout = DEFAULT_SESSION_TIMEOUT;
  ::memset( this->db_bits, 0, sizeof( this->db_bits ) );
  this->set_db( 0 );
  set_str( this->username, NULL );
  set_str( this->password, NULL );

  for ( int i = 0; i + 1 < argc; i += 2 ) {
    const char * k = argv[ i ],
               * v = argv[ i + 1 ];
    if ( k == NULL || v == NULL )
      continue;
    if ( ::strcmp( k, "shared" ) == 0 )
      this->shared = is_true( v );
    else if ( ::strcmp( k, "db" ) == 0 ) {
      if ( ! this->parse_db( v ) )
        ::fprintf( stderr, "redis cache: bad db \"%s\", using db 0\n", v );
    }
    else if ( ::strcmp( k, "session_timeout" ) == 0 ) {
      int secs = ::atoi( v );
      if ( secs > 0 )
        this->session_timeout = (uint32_t) secs;
    }
    else if ( ::strcmp( k, "redis_username" ) == 0 )
      set_str( this->username, v );
    else if ( ::strcmp( k, "redis_password" ) == 0 )
      set_str( this->password, v );
  }
}

void
EvRedisCache::set_prefix( const char *pref,  size_t preflen ) noexcept
{
  if ( preflen >= MAX_PREFIX )
    preflen = MAX_PREFIX - 1;
  ::memcpy( this->prefix, pref, preflen );
  this->prefix[ preflen ] = '\0';
  this->prefix_len = preflen;
}

int
EvRedisCache::connect( EvConnectParam &param ) noexcept
{
  if ( this->fd != -1 )
    return -1;
  this->parse_args( param.argc, param.argv );
  /* the session connections go to the same addresses */
  this->addr_count = 0;
  for ( const struct addrinfo *ai = param.ai; ai != NULL; ai = ai->ai_next ) {
    if ( this->addr_count == MAX_ADDR )
      break;
    if ( ai->ai_addr == NULL || ai->ai_addrlen > sizeof( this->addr[ 0 ] ) )
      continue;
    ::memcpy( &this->addr[ this->addr_count ], ai->ai_addr, ai->ai_addrlen );
    this->addr_len[ this->addr_count++ ] = (uint32_t) ai->ai_addrlen;
  }
  this->is_ready = false;
  this->cur_db   = 0;
  if ( EvTcpConnection::connect3( *this, param ) != 0 )
    return -1;
  if ( param.n != NULL )
    this->notify = param.n;
  /* auth, check that the highest db exists, select the lowest, then ready */
  this->send_auth();
  if ( this->db_last != this->db_first )
    this->send_select( this->db_last, CACHE_PEND_SWALLOW );
  this->send_select( this->db_first, CACHE_PEND_READY );
  this->idle_push_write();
  return 0;
}

void
EvRedisCache::do_pattern( const char *pat,  size_t len,  bool add ) noexcept
{
  PatternCvt cvt;
  if ( cvt.convert_glob( pat, len ) != 0 )
    return;
  uint32_t h = kv_crc_c( pat, cvt.prefixlen,
                         this->sub_route.prefix_seed( cvt.prefixlen ) );
  NotifyPattern npat( cvt, pat, len, h, false, 'R', *this );
  if ( add )
    this->sub_route.add_pat( npat );
  else
    this->sub_route.del_pat( npat );
}

void
EvRedisCache::do_patterns( bool add ) noexcept
{
  char pat[ MAX_PREFIX + 32 ];
  int  n;
  for ( int db = this->db_first; db <= this->db_last; db++ ) {
    if ( ! this->serves( db ) )
      continue;
    n = ::snprintf( pat, sizeof( pat ), "%.*s_db%d.*", (int) this->prefix_len,
                    this->prefix, db );
    this->do_pattern( pat, (size_t) n, add );
  }
  n = ::snprintf( pat, sizeof( pat ), "%.*s_all.*", (int) this->prefix_len,
                  this->prefix );
  this->do_pattern( pat, (size_t) n, add );
}

void
EvRedisCache::on_ready( void ) noexcept
{
  uint32_t ival = this->session_timeout / 4;
  if ( ival == 0 )
    ival = 1;
  this->is_ready = true;
  this->do_patterns( true );
  this->is_subscribed = true;
  this->poll.timer.add_timer_seconds( this->fd, ival, ++this->sweep_tid, 0 );
  if ( this->notify != NULL )
    this->notify->on_connect( *this );
}

void
EvRedisCache::release( void ) noexcept
{
  if ( this->is_subscribed ) {
    this->do_patterns( false );
    this->is_subscribed = false;
  }
  this->poll.timer.remove_timer( this->fd, this->sweep_tid, 0 );
  this->sweep_tid++;
  for ( uint32_t i = 0; i < this->sessions.size; i++ ) {
    for ( CacheSession *s = this->sessions.tab[ i ]; s != NULL; s = s->next ) {
      if ( s->conn != NULL ) {
        s->conn->session = NULL;
        s->conn->idle_push( EV_CLOSE );
        s->conn = NULL;
      }
    }
  }
  this->sessions.release();
  this->fail_pending();
  this->pend.release();
  this->is_ready = false;
  if ( this->notify != NULL )
    this->notify->on_shutdown( *this, NULL, 0 );
  this->EvConnection::release_buffers();
}

bool
EvRedisCache::timer_expire( uint64_t tid,  uint64_t ) noexcept
{
  if ( tid != this->sweep_tid || ! this->is_ready )
    return false;
  this->sweep_sessions();
  return true;
}

void
EvRedisCache::sweep_sessions( void ) noexcept
{
  uint64_t now = current_monotonic_time_ns(),
           tmo = (uint64_t) this->session_timeout * 1000000000ULL;
  for ( uint32_t i = 0; i < this->sessions.size; i++ ) {
    CacheSession * next;
    for ( CacheSession *s = this->sessions.tab[ i ]; s != NULL; s = next ) {
      next = s->next;
      if ( now - s->last_ns <= tmo )
        continue;
      if ( s->conn != NULL ) {
        if ( s->conn->pend.count != 0 ) /* blocked or waiting, not idle */
          continue;
        s->conn->session = NULL;
        s->conn->idle_push( EV_CLOSE );
        s->conn = NULL;
      }
      this->sessions.remove( s );
    }
  }
}

bool
EvRedisCache::connect_session( CacheSession &s ) noexcept
{
  struct addrinfo ai[ MAX_ADDR ];
  if ( this->addr_count == 0 )
    return false;
  ::memset( ai, 0, sizeof( ai ) );
  for ( uint32_t i = 0; i < this->addr_count; i++ ) {
    ai[ i ].ai_family   = ((struct sockaddr *) &this->addr[ i ])->sa_family;
    ai[ i ].ai_socktype = SOCK_STREAM;
    ai[ i ].ai_protocol = IPPROTO_TCP;
    ai[ i ].ai_addr     = (struct sockaddr *) &this->addr[ i ];
    ai[ i ].ai_addrlen  = this->addr_len[ i ];
    ai[ i ].ai_next     = ( i + 1 < this->addr_count ? &ai[ i + 1 ] : NULL );
  }
  EvRedisCacheConn * c =
    this->poll.get_free_list<EvRedisCacheConn, EvRedisCache &>(
      this->conn_sock_type, *this );
  if ( c == NULL )
    return false;
  EvConnectParam param( ai, DEFAULT_TCP_CONNECT_OPTS | OPT_CONNECT_NB,
                        "redis_cache_conn", this->sub_route.route_id );
  if ( EvTcpConnection::connect3( *c, param ) != 0 ) {
    this->poll.push_free_list( c );
    return false;
  }
  c->is_ready = true;
  c->cur_db   = 0;
  c->session  = &s;
  s.conn      = c;
  c->send_auth();
  return true;
}

void
EvRedisCache::publish_reply( const char *reply,  size_t reply_len,
                             const void *msg,  size_t msg_len ) noexcept
{
  EvPublish pub( reply, reply_len, NULL, 0, msg, msg_len, this->sub_route,
                 *this, kv_crc_c( reply, reply_len, 0 ), MD_STRING );
  this->sub_route.forward_msg( pub );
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

/* is it in the command table of this library */
static bool
cmd_known( const RespArg &a ) noexcept
{
  uint32_t name[ MAX_CMD_LEN / 4 + 1 ];
  if ( a.len == 0 || a.len > MAX_CMD_LEN )
    return false;
  ::memset( name, 0, sizeof( name ) );
  ::memcpy( name, a.str, a.len );
  uint32_t h   = get_redis_cmd_hash( name, a.len );
  RedisCmd cmd = get_redis_cmd( h );
  return cmd != NO_CMD && cmd_db[ cmd ].hash == h;
}

CacheCmdClass
EvRedisCache::classify( const RespArg *arg,  size_t argc ) noexcept
{
  /* these do not have one reply for one command */
  static const char * never[] = {
    "SUBSCRIBE", "PSUBSCRIBE", "SSUBSCRIBE", "UNSUBSCRIBE", "PUNSUBSCRIBE",
    "SUNSUBSCRIBE", "MONITOR", "SYNC", "PSYNC", "HELLO", NULL };
  /* these depend on, or change, the state of the connection */
  static const char * own[] = {
    "MULTI", "EXEC", "DISCARD", "WATCH", "UNWATCH", "BLPOP", "BRPOP",
    "BRPOPLPUSH", "BLMOVE", "BLMPOP", "BZPOPMIN", "BZPOPMAX", "BZMPOP",
    "WAIT", "WAITAOF", "CLIENT", "SELECT", "AUTH", "RESET", NULL };
  if ( cmd_in( arg[ 0 ], never ) )
    return CACHE_CMD_NEVER;
  if ( argc > 1 && cmd_eq( arg[ 0 ], "CLIENT" ) && cmd_eq( arg[ 1 ], "REPLY" ) )
    return CACHE_CMD_NEVER;
  if ( cmd_eq( arg[ 0 ], "QUIT" ) )
    return CACHE_CMD_QUIT;
  if ( cmd_in( arg[ 0 ], own ) )
    return CACHE_CMD_OWN;
  if ( cmd_eq( arg[ 0 ], "XREAD" ) || cmd_eq( arg[ 0 ], "XREADGROUP" ) ) {
    for ( size_t i = 1; i < argc; i++ )
      if ( cmd_eq( arg[ i ], "BLOCK" ) )
        return CACHE_CMD_OWN;
  }
  if ( ! cmd_known( arg[ 0 ] ) )
    return CACHE_CMD_UNKNOWN;
  return CACHE_CMD_OK;
}

uint8_t
EvRedisCache::is_psubscribed( const NotifyPattern &pat ) noexcept
{
  const char * s   = pat.pattern;
  size_t       len = pat.pattern_len;
  if ( ! this->is_subscribed || len <= this->prefix_len ||
       ::memcmp( s, this->prefix, this->prefix_len ) != 0 )
    return EV_NOT_SUBSCRIBED;
  s   += this->prefix_len;
  len -= this->prefix_len;
  if ( len == 6 && ::memcmp( s, "_all.*", 6 ) == 0 )
    return EV_SUBSCRIBED;
  if ( len > 5 && ::memcmp( s, "_db", 3 ) == 0 ) {
    size_t i  = 3;
    int    db = 0;
    while ( i < len && s[ i ] >= '0' && s[ i ] <= '9' && db < (int) MAX_DB )
      db = db * 10 + ( s[ i++ ] - '0' );
    if ( i > 3 && i + 2 == len && s[ i ] == '.' && s[ i + 1 ] == '*' &&
         this->serves( db ) )
      return EV_SUBSCRIBED;
  }
  return EV_NOT_SUBSCRIBED;
}

bool
EvRedisCache::on_msg( EvPublish &pub ) noexcept
{
  static const size_t MAX_ARG = 10;
  const char * sub       = pub.subject,
             * reply     = (const char *) pub.reply,
             * msg       = (const char *) pub.msg;
  size_t       len       = pub.subject_len,
               reply_len = pub.reply_len,
               msg_len   = pub.msg_len,
               argc      = 0;
  int          db;
  RespArg      arg[ MAX_ARG ];

  if ( ! this->is_ready || len <= this->prefix_len ||
       ::memcmp( sub, this->prefix, this->prefix_len ) != 0 )
    return true;
  sub += this->prefix_len;
  len -= this->prefix_len;
  if ( len > 5 && ::memcmp( sub, "_all.", 5 ) == 0 ) {
    db   = -1;
    sub += 5;
    len -= 5;
  }
  else if ( len > 3 && ::memcmp( sub, "_db", 3 ) == 0 ) {
    size_t i = 3;
    db = 0;
    while ( i < len && sub[ i ] >= '0' && sub[ i ] <= '9' && db < (int) MAX_DB )
      db = db * 10 + ( sub[ i++ ] - '0' );
    if ( i == 3 || i + 1 >= len || sub[ i ] != '.' || ! this->serves( db ) )
      return true;
    sub += i + 1;
    len -= i + 1;
  }
  else {
    return true;
  }
  /* sub is now the session */
  uint32_t       h   = kv_crc_c( sub, len, 0 );
  CacheSession * s   = ( this->shared ? NULL : this->sessions.find( sub, len, h ) );
  uint64_t       now = current_monotonic_time_ns();

  if ( msg_len == 0 ) { /* keep alive */
    this->keepalive_cnt++;
    if ( ! this->shared ) {
      if ( s == NULL )
        s = this->sessions.insert( sub, len, h );
      if ( s != NULL )
        s->last_ns = now;
    }
    if ( reply_len > 0 )
      this->publish_reply( reply, reply_len, ok_reply, sizeof( ok_reply ) - 1 );
    return true;
  }
  if ( msg[ 0 ] != '*' ||
       resp_frame( msg, msg_len, arg, MAX_ARG, argc ) != msg_len || argc == 0 ) {
    /* not one whole command:  it can not be sent, the server would close
     * the connection.  answer as the server does, and if the publisher has
     * its own connection, that is closed too */
    this->drop_cnt++;
    if ( reply_len > 0 )
      this->publish_reply( reply, reply_len, err_proto,
                           sizeof( err_proto ) - 1 );
    if ( s != NULL ) {
      if ( s->conn != NULL ) {
        s->conn->session = NULL;
        s->conn->idle_push( EV_CLOSE );
        s->conn = NULL;
      }
      this->sessions.remove( s );
    }
    return true;
  }
  CacheCmdClass cl  = classify( arg, argc );
  const char  * err = NULL;
  EvRedisPipe * pipe = this;

  if ( cl == CACHE_CMD_NEVER )
    err = err_unknown;
  else if ( s == NULL ) {
    if ( cl != CACHE_CMD_OK )
      err = err_shared;
  }
  else {
    s->last_ns = now;
    if ( s->conn == NULL ) {
      if ( cl == CACHE_CMD_QUIT ) { /* nothing to close */
        this->sessions.remove( s );
        err = ok_reply;
      }
      else if ( ! this->connect_session( *s ) )
        err = err_unavail;
    }
    if ( err == NULL ) {
      pipe = s->conn;
      if ( cl == CACHE_CMD_QUIT )
        s->conn->quit_sent = true;
    }
  }
  if ( err != NULL ) {
    if ( err != ok_reply )
      this->reject_cnt++;
    if ( reply_len > 0 )
      this->publish_reply( reply, reply_len, err, ::strlen( err ) );
    return true;
  }
  this->fwd_cnt++;
  bool flow = pipe->send_cmd( db, msg, msg_len, reply, reply_len );
  /* after these the db selected at the server is not what was last sent */
  if ( cl == CACHE_CMD_OWN ) {
    static const char * db_lost[] = { "SELECT", "EXEC", "DISCARD", "RESET",
                                      NULL };
    if ( cmd_in( arg[ 0 ], db_lost ) )
      pipe->cur_db = -1;
  }
  return flow;
}
