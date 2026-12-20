#define _POSIX_C_SOURCE 200809L
#define _XOPEN_SOURCE 700

#include <ctype.h>
#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <pthread.h>
#include <signal.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <sys/ioctl.h>
#include <sys/stat.h>
#include <termios.h>
#include <unistd.h>

#define C_RESET    "\x1b[0m"
#define C_SEP      "\x1b[38;2;92;86;82m"
#define C_SIZE     "\x1b[38;2;130;125;120m"
#define C_PCT      "\x1b[38;2;190;185;178m"
#define C_BAR      "\x1b[38;2;217;208;190m"
#define C_BAR_SEL  "\x1b[38;2;248;240;228m"
#define C_DIR      "\x1b[38;2;208;145;125m"
#define C_FILE     "\x1b[38;2;200;196;190m"
#define C_SEL_BG   "\x1b[48;2;206;130;138;38;2;26;22;22m"
#define C_SCROLL   "\x1b[38;2;217;208;190m"
#define C_HDR_PATH "\x1b[1;38;2;217;162;142m"
#define C_HDR_INFO "\x1b[38;2;150;144;138m"
#define C_SCAN     "\x1b[38;2;228;188;108m"

#define ARENA_BLOCK_SIZE (32u * 1024u)
#define MAX_WORKERS      8
#define BAR_WIDTH        14
#define WORKER_STACK     (256u * 1024u)

typedef struct ArenaBlock {
    struct ArenaBlock *next;
    size_t cap;
    size_t used;
    unsigned char data[];
} ArenaBlock;

typedef struct {
    ArenaBlock *head;
    ArenaBlock *cur;
} Arena;

static void *xmalloc(size_t n) {
    void *p = malloc(n ? n : 1);
    if (!p) {
        perror("malloc");
        exit(1);
    }
    return p;
}

static void *xrealloc(void *ptr, size_t n) {
    void *p = realloc(ptr, n ? n : 1);
    if (!p) {
        perror("realloc");
        exit(1);
    }
    return p;
}

static ArenaBlock *arena_new_block(size_t cap) {
    ArenaBlock *b = xmalloc(sizeof(ArenaBlock) + cap);
    b->next = NULL;
    b->cap = cap;
    b->used = 0;
    return b;
}

static void *arena_alloc(Arena *a, size_t size, size_t align) {
    if (!a->head) {
        size_t cap = size + align > ARENA_BLOCK_SIZE ? size + align : ARENA_BLOCK_SIZE;
        a->head = arena_new_block(cap);
        a->cur = a->head;
    }
    ArenaBlock *b = a->cur;
    size_t mask = align - 1;
    size_t pos = (b->used + mask) & ~mask;
    if (pos + size > b->cap) {
        size_t cap = size > ARENA_BLOCK_SIZE ? size : ARENA_BLOCK_SIZE;
        ArenaBlock *nb = arena_new_block(cap);
        nb->next = b->next;
        b->next = nb;
        a->cur = nb;
        b = nb;
        pos = 0;
    }
    b->used = pos + size;
    return b->data + pos;
}

static char *arena_strdup(Arena *a, const char *s) {
    size_t n = strlen(s) + 1;
    char *p = arena_alloc(a, n, 1);
    memcpy(p, s, n);
    return p;
}

static void arena_reset(Arena *a) {
    if (!a->head) return;
    for (ArenaBlock *b = a->head; b; b = b->next) b->used = 0;
    a->cur = a->head;
}

static void arena_free(Arena *a) {
    ArenaBlock *b = a->head;
    while (b) {
        ArenaBlock *next = b->next;
        free(b);
        b = next;
    }
    a->head = NULL;
    a->cur = NULL;
}

typedef struct {
    char  *data;
    size_t len;
    size_t cap;
} StrBuf;

static void sb_append(StrBuf *sb, const char *s, size_t n) {
    if (sb->len + n + 1 > sb->cap) {
        sb->cap = sb->cap ? sb->cap * 2 : 8192;
        while (sb->len + n + 1 > sb->cap) sb->cap *= 2;
        sb->data = xrealloc(sb->data, sb->cap);
    }
    memcpy(sb->data + sb->len, s, n);
    sb->len += n;
    sb->data[sb->len] = '\0';
}

static void sb_puts(StrBuf *sb, const char *s) {
    sb_append(sb, s, strlen(s));
}

typedef struct Node {
    uint64_t     size;
    uint64_t     items;
    int64_t      mtime_sec;
    const char  *name;
    struct Node *parent;
    struct Node *first_child;
    struct Node *next_sibling;
} Node;

typedef struct {
    dev_t dev;
    ino_t ino;
} InoKey;

typedef struct {
    InoKey  *keys;
    uint8_t *used;
    size_t   cap;
    size_t   len;
} InoSet;

typedef struct {
    Node          **q;
    size_t          head;
    size_t          tail;
    size_t          cap;
    int             active;
    bool            done;
    bool            abort;
    dev_t           root_dev;
    Arena          *arena;
    InoSet          seen_inodes;
    pthread_mutex_t mu;
    pthread_cond_t  cv;
    pthread_t      *threads;
    int             nthreads;
} ScanCtx;

typedef struct {
    const char *name;
    const Node *node;
    uint64_t    size;
    uint64_t    items;
    bool        is_dir;
} ViewItem;

typedef struct {
    char           root_path[PATH_MAX];
    Arena          arena;
    Arena          file_arena;
    Node          *root_node;
    Node          *cur_node;
    ScanCtx       *scan;
    ViewItem      *view;
    size_t         view_len;
    size_t         view_cap;
    ViewItem      *cur_files;
    size_t         cur_files_len;
    size_t         cur_files_cap;
    const Node    *cur_files_owner;
    uint64_t       cur_size;
    uint64_t       cur_items;
    int            selected;
    int            scroll;
    int            spin;
    int            term_rows;
    int            term_cols;
    StrBuf         render_buf;
    struct termios orig_term;
    bool           term_raw;
    bool           need_cache_save;
} App;

static volatile sig_atomic_t g_resized = 0;
static volatile sig_atomic_t g_quit    = 0;

static void join_path(char *out, size_t out_sz, const char *dir, const char *name) {
    if (out_sz == 0) return;
    size_t dlen = strlen(dir);
    size_t nlen = strlen(name);
    if (dlen == 1 && dir[0] == '/') {
        size_t copy = nlen < out_sz - 1 ? nlen : out_sz - 1;
        out[0] = '/';
        memcpy(out + 1, name, copy);
        out[1 + copy] = '\0';
    } else {
        size_t pos = dlen < out_sz - 1 ? dlen : out_sz - 1;
        memcpy(out, dir, pos);
        if (pos < out_sz - 1) out[pos++] = '/';
        size_t rem = out_sz - 1 - pos;
        size_t copy = nlen < rem ? nlen : rem;
        memcpy(out + pos, name, copy);
        out[pos + copy] = '\0';
    }
}

static void build_node_path(const Node *n, char *out, size_t out_sz) {
    const Node *stack[256];
    int depth = 0;
    const Node *cur = n;
    while (cur && depth < 256) {
        stack[depth++] = cur;
        cur = cur->parent;
    }
    if (depth == 0) {
        out[0] = '\0';
        return;
    }
    snprintf(out, out_sz, "%s", stack[depth - 1]->name);
    for (int i = depth - 2; i >= 0; i--) {
        char tmp[PATH_MAX];
        join_path(tmp, sizeof(tmp), out, stack[i]->name);
        snprintf(out, out_sz, "%s", tmp);
    }
}

static size_t utf8_len(const char *s) {
    size_t n = 0;
    const unsigned char *p = (const unsigned char *)s;
    while (*p) {
        if ((*p & 0xC0) != 0x80) n++;
        p++;
    }
    return n;
}

static void sb_append_clipped(StrBuf *sb, const char *s, size_t max_chars) {
    size_t chars = 0;
    const char *p = s;
    while (*p && chars < max_chars) {
        unsigned char c = (unsigned char)*p;
        size_t step = 1;
        if ((c & 0xE0) == 0xC0) step = 2;
        else if ((c & 0xF0) == 0xE0) step = 3;
        else if ((c & 0xF8) == 0xF0) step = 4;
        for (size_t k = 1; k < step; k++) {
            if (!p[k]) {
                step = k;
                break;
            }
        }
        sb_append(sb, p, step);
        p += step;
        chars++;
    }
}

static void format_size(uint64_t bytes, char *out, size_t out_sz) {
    static const char *const units[] = {"B", "KiB", "MiB", "GiB", "TiB", "PiB"};
    if (bytes < 1024u) {
        snprintf(out, out_sz, "%7llu %-3s", (unsigned long long)bytes, units[0]);
        return;
    }
    double val = (double)bytes;
    int u = 0;
    while (val >= 1024.0 && u < 5) {
        val /= 1024.0;
        u++;
    }
    snprintf(out, out_sz, "%7.2f %-3s", val, units[u]);
}

static void format_count(uint64_t count, char *out, size_t out_sz) {
    if (count >= 1000000u) {
        snprintf(out, out_sz, "%.1fM", (double)count / 1000000.0);
    } else if (count >= 1000u) {
        snprintf(out, out_sz, "%.1fK", (double)count / 1000.0);
    } else {
        snprintf(out, out_sz, "%llu", (unsigned long long)count);
    }
}

static void on_sigwinch(int sig) {
    (void)sig;
    g_resized = 1;
}

static void on_sigint(int sig) {
    (void)sig;
    g_quit = 1;
}

static void update_term_size(App *app) {
    struct winsize ws;
    if (ioctl(STDOUT_FILENO, TIOCGWINSZ, &ws) == 0 && ws.ws_row > 0 && ws.ws_col > 0) {
        app->term_rows = ws.ws_row;
        app->term_cols = ws.ws_col;
    } else {
        app->term_rows = 24;
        app->term_cols = 80;
    }
}

static void disable_raw_mode(App *app) {
    if (!app->term_raw) return;
    const char *seq = "\x1b[?25h\x1b[0m\x1b[?1049l";
    (void)!write(STDOUT_FILENO, seq, strlen(seq));
    tcsetattr(STDIN_FILENO, TCSAFLUSH, &app->orig_term);
    app->term_raw = false;
}

static void enable_raw_mode(App *app) {
    if (tcgetattr(STDIN_FILENO, &app->orig_term) == -1) {
        perror("tcgetattr");
        exit(1);
    }
    struct termios raw = app->orig_term;
    raw.c_iflag &= ~(tcflag_t)(BRKINT | ICRNL | INPCK | ISTRIP | IXON);
    raw.c_oflag &= ~(tcflag_t)(OPOST);
    raw.c_cflag |= (CS8);
    raw.c_lflag &= ~(tcflag_t)(ECHO | ICANON | IEXTEN | ISIG);
    raw.c_cc[VMIN] = 0;
    raw.c_cc[VTIME] = 1;
    if (tcsetattr(STDIN_FILENO, TCSAFLUSH, &raw) == -1) {
        perror("tcsetattr");
        exit(1);
    }
    app->term_raw = true;
    const char *seq = "\x1b[?1049h\x1b[?25l\x1b[2J\x1b[H";
    (void)!write(STDOUT_FILENO, seq, strlen(seq));
}

static uint64_t hash_ino(dev_t d, ino_t i) {
    uint64_t h = ((uint64_t)d * 11400714819323198485ULL) ^ ((uint64_t)i * 14029467366897019727ULL);
    h ^= h >> 33;
    h *= 0xff51afd7ed558ccdULL;
    h ^= h >> 33;
    return h;
}

static void inoset_grow(InoSet *s) {
    size_t new_cap = s->cap ? s->cap * 2 : 1024;
    InoKey *nk = xmalloc(new_cap * sizeof(InoKey));
    uint8_t *nu = calloc(new_cap, 1);
    if (!nu) exit(1);
    for (size_t i = 0; i < s->cap; i++) {
        if (s->used[i]) {
            size_t idx = (size_t)(hash_ino(s->keys[i].dev, s->keys[i].ino) & (new_cap - 1));
            while (nu[idx]) idx = (idx + 1) & (new_cap - 1);
            nk[idx] = s->keys[i];
            nu[idx] = 1;
        }
    }
    free(s->keys);
    free(s->used);
    s->keys = nk;
    s->used = nu;
    s->cap = new_cap;
}

static bool inoset_insert(InoSet *s, dev_t d, ino_t ino) {
    if (s->len * 2 >= s->cap) inoset_grow(s);
    size_t idx = (size_t)(hash_ino(d, ino) & (s->cap - 1));
    while (s->used[idx]) {
        if (s->keys[idx].dev == d && s->keys[idx].ino == ino) return false;
        idx = (idx + 1) & (s->cap - 1);
    }
    s->keys[idx].dev = d;
    s->keys[idx].ino = ino;
    s->used[idx] = 1;
    s->len++;
    return true;
}

static void inoset_free(InoSet *s) {
    free(s->keys);
    free(s->used);
    s->keys = NULL;
    s->used = NULL;
    s->cap = 0;
    s->len = 0;
}

static bool is_virtual_fs_path(const char *path) {
    return strcmp(path, "/proc") == 0 ||
           strcmp(path, "/sys") == 0 ||
           strcmp(path, "/dev") == 0 ||
           strcmp(path, "/run") == 0;
}

static void node_add_child_locked(Node *parent, Node *child) {
    child->parent = parent;
    child->next_sibling = parent->first_child;
    parent->first_child = child;
}

static void scan_push_locked(ScanCtx *ctx, Node *n) {
    if (ctx->tail == ctx->cap) {
        ctx->cap = ctx->cap ? ctx->cap * 2 : 128;
        ctx->q = xrealloc(ctx->q, ctx->cap * sizeof(Node *));
    }
    ctx->q[ctx->tail++] = n;
    pthread_cond_signal(&ctx->cv);
}

static void propagate_locked(Node *dir, uint64_t add_bytes, uint64_t add_items) {
    for (Node *p = dir; p; p = p->parent) {
        p->size += add_bytes;
        p->items += add_items;
    }
}

static void *scan_worker(void *arg) {
    ScanCtx *ctx = (ScanCtx *)arg;
    for (;;) {
        pthread_mutex_lock(&ctx->mu);
        while (!ctx->done && !ctx->abort && ctx->head == ctx->tail) {
            if (ctx->active == 0) {
                ctx->done = true;
                pthread_cond_broadcast(&ctx->cv);
                pthread_mutex_unlock(&ctx->mu);
                return NULL;
            }
            pthread_cond_wait(&ctx->cv, &ctx->mu);
        }
        if (ctx->done || ctx->abort) {
            pthread_mutex_unlock(&ctx->mu);
            return NULL;
        }
        Node *dir = ctx->q[ctx->head++];
        ctx->active++;
        char dir_path[PATH_MAX];
        build_node_path(dir, dir_path, sizeof(dir_path));
        pthread_mutex_unlock(&ctx->mu);

        if (is_virtual_fs_path(dir_path)) {
            pthread_mutex_lock(&ctx->mu);
            ctx->active--;
            if (ctx->head == ctx->tail && ctx->active == 0) {
                ctx->done = true;
                pthread_cond_broadcast(&ctx->cv);
            }
            pthread_mutex_unlock(&ctx->mu);
            continue;
        }

        DIR *dp = opendir(dir_path);
        if (dp) {
            int dfd = dirfd(dp);
            uint64_t add_bytes = 0;
            uint64_t add_items = 0;
            struct dirent *de;

            while ((de = readdir(dp)) != NULL) {
                if (de->d_name[0] == '.' &&
                    (de->d_name[1] == '\0' || (de->d_name[1] == '.' && de->d_name[2] == '\0')))
                    continue;

                struct stat st;
                if (fstatat(dfd, de->d_name, &st, AT_SYMLINK_NOFOLLOW) != 0) continue;

                if (S_ISDIR(st.st_mode)) {
                    pthread_mutex_lock(&ctx->mu);
                    if (ctx->abort) {
                        pthread_mutex_unlock(&ctx->mu);
                        break;
                    }
                    Node *child = arena_alloc(ctx->arena, sizeof(Node), _Alignof(Node));
                    child->size = 0;
                    child->items = 0;
                    child->mtime_sec = (int64_t)st.st_mtime;
                    child->name = arena_strdup(ctx->arena, de->d_name);
                    child->first_child = NULL;
                    node_add_child_locked(dir, child);
                    if (st.st_dev == ctx->root_dev) {
                        scan_push_locked(ctx, child);
                    }
                    pthread_mutex_unlock(&ctx->mu);
                    add_items++;
                } else {
                    if (st.st_dev != ctx->root_dev) continue;
                    if (st.st_nlink > 1) {
                        pthread_mutex_lock(&ctx->mu);
                        bool fresh = inoset_insert(&ctx->seen_inodes, st.st_dev, st.st_ino);
                        pthread_mutex_unlock(&ctx->mu);
                        if (!fresh) continue;
                    }
                    uint64_t sz = (uint64_t)st.st_blocks * 512u;
                    if (sz == 0 && st.st_size > 0 && S_ISLNK(st.st_mode))
                        sz = (uint64_t)st.st_size;
                    add_bytes += sz;
                    add_items++;
                }
            }
            closedir(dp);

            if (add_bytes > 0 || add_items > 0) {
                pthread_mutex_lock(&ctx->mu);
                propagate_locked(dir, add_bytes, add_items);
                pthread_mutex_unlock(&ctx->mu);
            }
        }

        pthread_mutex_lock(&ctx->mu);
        ctx->active--;
        if (ctx->head == ctx->tail && ctx->active == 0) {
            ctx->done = true;
            pthread_cond_broadcast(&ctx->cv);
        }
        pthread_mutex_unlock(&ctx->mu);
    }
}

static int detect_workers(void) {
    long n = sysconf(_SC_NPROCESSORS_ONLN);
    if (n < 2) return 2;
    if (n > MAX_WORKERS) return MAX_WORKERS;
    return (int)n;
}

static void stop_scan(App *app) {
    if (!app->scan) return;
    ScanCtx *ctx = app->scan;
    pthread_mutex_lock(&ctx->mu);
    ctx->abort = true;
    pthread_cond_broadcast(&ctx->cv);
    pthread_mutex_unlock(&ctx->mu);

    for (int i = 0; i < ctx->nthreads; i++) {
        if (ctx->threads[i]) pthread_join(ctx->threads[i], NULL);
    }
    free(ctx->threads);
    free(ctx->q);
    inoset_free(&ctx->seen_inodes);
    pthread_cond_destroy(&ctx->cv);
    pthread_mutex_destroy(&ctx->mu);
    free(ctx);
    app->scan = NULL;
}

static bool scan_is_done(App *app) {
    if (!app->scan) return true;
    pthread_mutex_lock(&app->scan->mu);
    bool d = app->scan->done;
    pthread_mutex_unlock(&app->scan->mu);
    return d;
}

static void start_scan(App *app, bool blocking) {
    stop_scan(app);
    app->root_node = NULL;
    app->cur_node = NULL;
    app->cur_files_owner = NULL;
    arena_free(&app->arena);

    struct stat rst;
    if (stat(app->root_path, &rst) != 0) return;

    Node *root = arena_alloc(&app->arena, sizeof(Node), _Alignof(Node));
    root->size = 0;
    root->items = 0;
    root->mtime_sec = (int64_t)rst.st_mtime;
    root->name = arena_strdup(&app->arena, app->root_path);
    root->parent = NULL;
    root->first_child = NULL;
    root->next_sibling = NULL;

    ScanCtx *ctx = xmalloc(sizeof(ScanCtx));
    memset(ctx, 0, sizeof(*ctx));
    ctx->arena = &app->arena;
    ctx->root_dev = rst.st_dev;
    pthread_mutex_init(&ctx->mu, NULL);
    pthread_cond_init(&ctx->cv, NULL);
    scan_push_locked(ctx, root);

    pthread_attr_t attr;
    pthread_attr_init(&attr);
    pthread_attr_setstacksize(&attr, WORKER_STACK);

    int nw = detect_workers();
    ctx->threads = xmalloc((size_t)nw * sizeof(pthread_t));
    ctx->nthreads = nw;
    for (int i = 0; i < nw; i++) {
        if (pthread_create(&ctx->threads[i], &attr, scan_worker, ctx) != 0) {
            scan_worker(ctx);
            ctx->threads[i] = (pthread_t)0;
        }
    }
    pthread_attr_destroy(&attr);

    app->root_node = root;
    app->cur_node = root;
    app->scan = ctx;
    app->selected = 0;
    app->scroll = 0;

    if (blocking) {
        for (int i = 0; i < ctx->nthreads; i++) {
            if (ctx->threads[i]) {
                pthread_join(ctx->threads[i], NULL);
                ctx->threads[i] = (pthread_t)0;
            }
        }
        stop_scan(app);
    }
}

static void refresh_cur_files(App *app) {
    if (!app->cur_node) {
        app->cur_files_len = 0;
        app->cur_files_owner = NULL;
        return;
    }
    if (app->cur_files_owner == app->cur_node) return;

    app->cur_files_len = 0;
    arena_reset(&app->file_arena);
    app->cur_files_owner = app->cur_node;

    char dir_path[PATH_MAX];
    build_node_path(app->cur_node, dir_path, sizeof(dir_path));

    DIR *dp = opendir(dir_path);
    if (!dp) return;
    int dfd = dirfd(dp);

    struct dirent *de;
    while ((de = readdir(dp)) != NULL) {
        if (de->d_name[0] == '.' &&
            (de->d_name[1] == '\0' || (de->d_name[1] == '.' && de->d_name[2] == '\0')))
            continue;
        struct stat st;
        if (fstatat(dfd, de->d_name, &st, AT_SYMLINK_NOFOLLOW) != 0 || S_ISDIR(st.st_mode))
            continue;

        if (app->cur_files_len == app->cur_files_cap) {
            app->cur_files_cap = app->cur_files_cap ? app->cur_files_cap * 2 : 32;
            app->cur_files = xrealloc(app->cur_files, app->cur_files_cap * sizeof(ViewItem));
        }
        uint64_t sz = (uint64_t)st.st_blocks * 512u;
        if (sz == 0 && st.st_size > 0 && S_ISLNK(st.st_mode))
            sz = (uint64_t)st.st_size;

        ViewItem *vi = &app->cur_files[app->cur_files_len++];
        vi->name = arena_strdup(&app->file_arena, de->d_name);
        vi->node = NULL;
        vi->size = sz;
        vi->items = 1;
        vi->is_dir = false;
    }
    closedir(dp);
}

static int cmp_view_desc(const void *a, const void *b) {
    const ViewItem *va = (const ViewItem *)a;
    const ViewItem *vb = (const ViewItem *)b;
    if (va->size != vb->size) return (vb->size > va->size) ? 1 : -1;
    return strcasecmp(va->name, vb->name);
}

static int cmp_view_asc(const void *a, const void *b) {
    const ViewItem *va = (const ViewItem *)a;
    const ViewItem *vb = (const ViewItem *)b;
    if (va->size != vb->size) return (va->size > vb->size) ? 1 : -1;
    return strcasecmp(va->name, vb->name);
}

static void rebuild_view(App *app, bool ascending) {
    app->view_len = 0;
    app->cur_size = 0;
    app->cur_items = 0;
    if (!app->cur_node) return;

    refresh_cur_files(app);

    if (app->scan) pthread_mutex_lock(&app->scan->mu);
    app->cur_size = app->cur_node->size;
    app->cur_items = app->cur_node->items;
    size_t nchild = 0;
    for (Node *c = app->cur_node->first_child; c; c = c->next_sibling) nchild++;
    size_t total = nchild + app->cur_files_len;
    if (total > app->view_cap) {
        app->view_cap = total < 64 ? 64 : total;
        app->view = xrealloc(app->view, app->view_cap * sizeof(ViewItem));
    }
    for (Node *c = app->cur_node->first_child; c; c = c->next_sibling) {
        ViewItem *vi = &app->view[app->view_len++];
        vi->name = c->name;
        vi->node = c;
        vi->size = c->size;
        vi->items = c->items;
        vi->is_dir = true;
    }
    if (app->scan) pthread_mutex_unlock(&app->scan->mu);

    for (size_t i = 0; i < app->cur_files_len; i++) {
        app->view[app->view_len++] = app->cur_files[i];
    }

    if (app->view_len > 1) {
        qsort(app->view, app->view_len, sizeof(ViewItem),
              ascending ? cmp_view_asc : cmp_view_desc);
    }

    if (app->selected >= (int)app->view_len)
        app->selected = (int)app->view_len - 1;
    if (app->selected < 0)
        app->selected = 0;
}

static void sb_append_bar(StrBuf *sb, double pct, bool sel) {
    static const char *const frac[] = {" ", "▏", "▎", "▍", "▌", "▋", "▊", "▉", "█"};
    double total_eighths = pct * (double)BAR_WIDTH * 8.0 / 100.0;
    if (total_eighths < 0.0) total_eighths = 0.0;
    if (total_eighths > (double)(BAR_WIDTH * 8)) total_eighths = (double)(BAR_WIDTH * 8);
    int full = (int)(total_eighths / 8.0);
    int rem = (int)(total_eighths - (double)(full * 8));
    if (pct > 0.0 && full == 0 && rem == 0) rem = 1;

    for (int b = 0; b < BAR_WIDTH; b++) {
        if (b < full) {
            sb_puts(sb, sel ? C_BAR_SEL : C_BAR);
            sb_puts(sb, "█");
        } else if (b == full && rem > 0) {
            sb_puts(sb, sel ? C_BAR_SEL : C_BAR);
            sb_puts(sb, frac[rem]);
        } else {
            if (sel) sb_puts(sb, C_SEL_BG);
            sb_puts(sb, " ");
        }
    }
    if (sel) sb_puts(sb, C_SEL_BG);
}

static void render(App *app) {
    int tw = app->term_cols;
    int th = app->term_rows;
    if (tw < 20 || th < 4) return;

    int body_h = th - 2;
    if (body_h < 1) body_h = 1;

    if (app->selected < app->scroll) app->scroll = app->selected;
    if (app->selected >= app->scroll + body_h) app->scroll = app->selected - body_h + 1;
    if (app->scroll < 0) app->scroll = 0;

    bool scanning = !scan_is_done(app);
    static const char *const spin_frames[] = {"⠋", "⠙", "⠹", "⠸", "⠼", "⠴", "⠦", "⠧"};

    StrBuf *sb = &app->render_buf;
    sb->len = 0;
    sb_puts(sb, "\x1b[?25l\x1b[H");

    char cur_path[PATH_MAX];
    if (app->cur_node) build_node_path(app->cur_node, cur_path, sizeof(cur_path));
    else snprintf(cur_path, sizeof(cur_path), "%s", app->root_path);

    char sz_tot[32], cnt_tot[32];
    format_size(app->cur_size, sz_tot, sizeof(sz_tot));
    format_count(app->cur_items, cnt_tot, sizeof(cnt_tot));

    sb_puts(sb, "\x1b[2K");
    sb_puts(sb, C_HDR_PATH);
    size_t max_path = (size_t)(tw > 36 ? tw - 32 : tw);
    sb_append_clipped(sb, cur_path, max_path);
    sb_puts(sb, C_HDR_INFO);
    char meta[96];
    snprintf(meta, sizeof(meta), "  %s  (%s items)", sz_tot, cnt_tot);
    sb_puts(sb, meta);
    if (scanning) {
        sb_puts(sb, "  ");
        sb_puts(sb, C_SCAN);
        sb_puts(sb, spin_frames[app->spin & 7]);
        sb_puts(sb, " scanning");
    }
    sb_puts(sb, C_RESET);
    sb_puts(sb, "\r\n");

    sb_puts(sb, "\x1b[2K");
    sb_puts(sb, C_SEP);
    for (int i = 0; i < tw; i++) sb_puts(sb, "─");
    sb_puts(sb, C_RESET);
    sb_puts(sb, "\r\n");

    uint64_t parent_sz = app->cur_size > 0 ? app->cur_size : 1;
    bool need_scroll = ((int)app->view_len > body_h);
    int sb_thumb_pos = 0;
    int sb_thumb_h = body_h;
    if (need_scroll) {
        sb_thumb_h = (int)((double)body_h * (double)body_h / (double)app->view_len);
        if (sb_thumb_h < 1) sb_thumb_h = 1;
        int max_scroll = (int)app->view_len - body_h;
        sb_thumb_pos = (int)((double)app->scroll * (double)(body_h - sb_thumb_h) / (double)max_scroll);
    }

    int content_w = need_scroll ? tw - 1 : tw;
    int prefix_w = 11 + 3 + 6 + 1 + BAR_WIDTH + 3;
    int name_w = content_w - prefix_w;
    if (name_w < 4) name_w = 4;

    for (int y = 0; y < body_h; y++) {
        int idx = app->scroll + y;
        char pos[32];
        snprintf(pos, sizeof(pos), "\x1b[%d;1H\x1b[2K", y + 3);
        sb_puts(sb, pos);

        if (idx < (int)app->view_len) {
            const ViewItem *vi = &app->view[idx];
            bool sel = (idx == app->selected);
            double pct = (double)vi->size * 100.0 / (double)parent_sz;
            if (pct > 100.0) pct = 100.0;

            char sz_buf[32], pct_buf[16];
            format_size(vi->size, sz_buf, sizeof(sz_buf));
            snprintf(pct_buf, sizeof(pct_buf), "%5.1f%%", pct);

            sb_puts(sb, sel ? C_SEL_BG : C_SIZE);
            sb_puts(sb, sz_buf);
            if (!sel) sb_puts(sb, C_SEP);
            sb_puts(sb, " │ ");
            if (!sel) sb_puts(sb, C_PCT);
            sb_puts(sb, pct_buf);
            sb_puts(sb, " ");
            sb_append_bar(sb, pct, sel);
            if (!sel) sb_puts(sb, C_SEP);
            sb_puts(sb, " │ ");
            if (!sel) sb_puts(sb, vi->is_dir ? C_DIR : C_FILE);

            size_t avail = (size_t)name_w;
            if (vi->is_dir && avail > 1) {
                sb_puts(sb, "/");
                sb_append_clipped(sb, vi->name, avail - 1);
            } else {
                sb_append_clipped(sb, vi->name, avail);
            }

            if (sel) {
                int used = prefix_w + (int)(vi->is_dir ? 1 : 0) + (int)utf8_len(vi->name);
                if (used < content_w) {
                    for (int k = used; k < content_w; k++) sb_append(sb, " ", 1);
                }
            }
            sb_puts(sb, C_RESET);
        }

        if (need_scroll) {
            bool is_thumb = (y >= sb_thumb_pos && y < sb_thumb_pos + sb_thumb_h);
            snprintf(pos, sizeof(pos), "\x1b[%d;%dH", y + 3, tw);
            sb_puts(sb, pos);
            sb_puts(sb, is_thumb ? C_SCROLL : C_SEP);
            sb_puts(sb, is_thumb ? "▐" : "│");
            sb_puts(sb, C_RESET);
        }
    }

    sb_puts(sb, "\x1b[1;1H\x1b[?25l");
    (void)!write(STDOUT_FILENO, sb->data, sb->len);
}

static void move_sel(App *app, int delta) {
    if (app->view_len == 0) return;
    int next = app->selected + delta;
    if (next < 0) next = 0;
    if (next >= (int)app->view_len) next = (int)app->view_len - 1;
    app->selected = next;
}

static void enter_dir(App *app) {
    if (app->view_len == 0) return;
    const ViewItem *vi = &app->view[app->selected];
    if (!vi->is_dir || !vi->node) return;
    app->cur_node = (Node *)vi->node;
    app->cur_files_owner = NULL;
    app->selected = 0;
    app->scroll = 0;
    rebuild_view(app, false);
}

static void go_up(App *app) {
    if (!app->cur_node || !app->cur_node->parent) return;
    Node *prev = app->cur_node;
    app->cur_node = app->cur_node->parent;
    app->cur_files_owner = NULL;
    app->selected = 0;
    rebuild_view(app, false);
    for (size_t i = 0; i < app->view_len; i++) {
        if (app->view[i].node == prev) {
            app->selected = (int)i;
            break;
        }
    }
}

static uint64_t fnv1a_path(const char *s) {
    uint64_t h = 14695981039346656037ULL;
    for (const unsigned char *p = (const unsigned char *)s; *p; p++) {
        h ^= (uint64_t)*p;
        h *= 1099511628211ULL;
    }
    return h;
}

static bool get_cache_path(const char *root_path, char *out, size_t out_sz, bool ensure_dir) {
    const char *home = getenv("HOME");
    if (!home || !*home) return false;

    char d1[PATH_MAX], d2[PATH_MAX];
    join_path(d1, sizeof(d1), home, ".config");
    join_path(d2, sizeof(d2), d1, "da");
    if (ensure_dir) {
        mkdir(d1, 0755);
        mkdir(d2, 0755);
    }
    uint64_t h = fnv1a_path(root_path);
    char fname[32];
    snprintf(fname, sizeof(fname), "%016llx.cache", (unsigned long long)h);
    join_path(out, out_sz, d2, fname);
    return true;
}

static void save_node_rec(FILE *fp, const Node *n) {
    uint32_t name_len = (uint32_t)strlen(n->name);
    uint32_t nchild = 0;
    for (Node *c = n->first_child; c; c = c->next_sibling) nchild++;
    fwrite(&n->size, sizeof(uint64_t), 1, fp);
    fwrite(&n->items, sizeof(uint64_t), 1, fp);
    fwrite(&n->mtime_sec, sizeof(int64_t), 1, fp);
    fwrite(&name_len, sizeof(uint32_t), 1, fp);
    fwrite(&nchild, sizeof(uint32_t), 1, fp);
    fwrite(n->name, 1, name_len, fp);
    for (Node *c = n->first_child; c; c = c->next_sibling) {
        save_node_rec(fp, c);
    }
}

static void save_cache(const App *app) {
    if (!app->root_node) return;
    char cpath[PATH_MAX];
    if (!get_cache_path(app->root_path, cpath, sizeof(cpath), true)) return;
    FILE *fp = fopen(cpath, "wb");
    if (!fp) return;
    static const char magic[4] = {'D', 'A', 'C', '3'};
    uint32_t rlen = (uint32_t)strlen(app->root_path);
    fwrite(magic, 1, 4, fp);
    fwrite(&rlen, sizeof(uint32_t), 1, fp);
    fwrite(app->root_path, 1, rlen, fp);
    save_node_rec(fp, app->root_node);
    fclose(fp);
}

static Node *load_node_rec(FILE *fp, Arena *a, Node *parent) {
    uint64_t sz = 0, items = 0;
    int64_t mtime = 0;
    uint32_t name_len = 0, nchild = 0;
    if (fread(&sz, sizeof(uint64_t), 1, fp) != 1) return NULL;
    if (fread(&items, sizeof(uint64_t), 1, fp) != 1) return NULL;
    if (fread(&mtime, sizeof(int64_t), 1, fp) != 1) return NULL;
    if (fread(&name_len, sizeof(uint32_t), 1, fp) != 1) return NULL;
    if (fread(&nchild, sizeof(uint32_t), 1, fp) != 1) return NULL;
    if (name_len >= PATH_MAX) return NULL;

    char name[PATH_MAX];
    if (fread(name, 1, name_len, fp) != name_len) return NULL;
    name[name_len] = '\0';

    Node *n = arena_alloc(a, sizeof(Node), _Alignof(Node));
    n->size = sz;
    n->items = items;
    n->mtime_sec = mtime;
    n->name = arena_strdup(a, name);
    n->parent = parent;
    n->first_child = NULL;
    n->next_sibling = NULL;

    for (uint32_t i = 0; i < nchild; i++) {
        Node *child = load_node_rec(fp, a, n);
        if (!child) return NULL;
        child->next_sibling = n->first_child;
        n->first_child = child;
    }
    return n;
}

static bool load_cache(App *app) {
    char cpath[PATH_MAX];
    if (!get_cache_path(app->root_path, cpath, sizeof(cpath), false)) return false;
    FILE *fp = fopen(cpath, "rb");
    if (!fp) return false;

    char magic[4];
    uint32_t rlen = 0;
    if (fread(magic, 1, 4, fp) != 4 || memcmp(magic, "DAC3", 4) != 0 ||
        fread(&rlen, sizeof(uint32_t), 1, fp) != 1 || rlen >= PATH_MAX) {
        fclose(fp);
        return false;
    }
    char rbuf[PATH_MAX];
    if (fread(rbuf, 1, rlen, fp) != rlen) {
        fclose(fp);
        return false;
    }
    rbuf[rlen] = '\0';
    if (strcmp(rbuf, app->root_path) != 0) {
        fclose(fp);
        return false;
    }

    Arena tmp = {0};
    Node *root = load_node_rec(fp, &tmp, NULL);
    fclose(fp);
    if (!root) {
        arena_free(&tmp);
        return false;
    }

    stop_scan(app);
    arena_free(&app->arena);
    app->arena = tmp;
    app->root_node = root;
    app->cur_node = root;
    app->cur_files_owner = NULL;
    app->selected = 0;
    app->scroll = 0;
    return true;
}

static bool cache_is_fresh(const Node *root) {
    if (!root) return false;
    struct stat rst;
    if (stat(root->name, &rst) != 0) return false;
    if ((int64_t)rst.st_mtime != root->mtime_sec) return false;

    for (Node *c = root->first_child; c; c = c->next_sibling) {
        char cpath[PATH_MAX];
        join_path(cpath, sizeof(cpath), root->name, c->name);
        struct stat cst;
        if (lstat(cpath, &cst) != 0 || !S_ISDIR(cst.st_mode)) return false;
        if (cst.st_dev == rst.st_dev && (int64_t)cst.st_mtime != c->mtime_sec)
            return false;
    }
    return true;
}

static void handle_key(App *app, unsigned char c) {
    if (c == 0x1b) {
        unsigned char seq[4];
        ssize_t n = read(STDIN_FILENO, &seq[0], 1);
        if (n <= 0) {
            g_quit = 1;
            return;
        }
        if (seq[0] == '[') {
            n = read(STDIN_FILENO, &seq[1], 1);
            if (n <= 0) return;
            switch (seq[1]) {
                case 'A': move_sel(app, -1); break;
                case 'B': move_sel(app,  1); break;
                case 'C': enter_dir(app); break;
                case 'D': go_up(app); break;
                case '5':
                    (void)!read(STDIN_FILENO, &seq[2], 1);
                    move_sel(app, -(app->term_rows / 2));
                    break;
                case '6':
                    (void)!read(STDIN_FILENO, &seq[2], 1);
                    move_sel(app,  (app->term_rows / 2));
                    break;
                default: break;
            }
        }
        return;
    }

    switch (c) {
        case 'q':
        case 0x03:
            g_quit = 1;
            break;
        case 'j':
        case 0x0a:
            move_sel(app, 1);
            break;
        case 'k':
        case 0x0b:
            move_sel(app, -1);
            break;
        case 0x04:
            move_sel(app, app->term_rows / 2);
            break;
        case 0x15:
            move_sel(app, -(app->term_rows / 2));
            break;
        case 'l':
        case 0x0d:
            enter_dir(app);
            break;
        case 'h':
        case 0x7f:
        case 0x08:
            go_up(app);
            break;
        case 'r':
            start_scan(app, false);
            app->need_cache_save = true;
            rebuild_view(app, false);
            break;
        default:
            break;
    }
}

static void print_non_interactive(App *app) {
    bool tty = isatty(STDOUT_FILENO) != 0;
    if (!load_cache(app) || !cache_is_fresh(app->root_node)) {
        start_scan(app, true);
        save_cache(app);
    }
    rebuild_view(app, true);

    char sz_buf[32];
    for (size_t i = 0; i < app->view_len; i++) {
        const ViewItem *vi = &app->view[i];
        format_size(vi->size, sz_buf, sizeof(sz_buf));
        if (tty) {
            printf("%s%s%s %s%s%s\n",
                   C_SIZE, sz_buf, C_RESET,
                   vi->is_dir ? C_DIR : C_FILE,
                   vi->name, C_RESET);
        } else {
            printf("%s %s\n", sz_buf, vi->name);
        }
    }
    format_size(app->cur_size, sz_buf, sizeof(sz_buf));
    if (tty) {
        printf("%s%s%s %stotal%s\n", C_SIZE, sz_buf, C_RESET, C_FILE, C_RESET);
    } else {
        printf("%s total\n", sz_buf);
    }
}

static void app_cleanup(App *app) {
    stop_scan(app);
    free(app->view);
    free(app->cur_files);
    free(app->render_buf.data);
    arena_free(&app->file_arena);
    arena_free(&app->arena);
}

int main(int argc, char **argv) {
    bool non_interactive = false;
    const char *start = ".";

    for (int i = 1; i < argc; i++) {
        if (strcmp(argv[i], "-n") == 0) {
            non_interactive = true;
        } else {
            start = argv[i];
        }
    }

    App app;
    memset(&app, 0, sizeof(app));
    if (!realpath(start, app.root_path)) {
        perror("realpath");
        return 1;
    }

    if (non_interactive) {
        print_non_interactive(&app);
        app_cleanup(&app);
        return 0;
    }

    signal(SIGWINCH, on_sigwinch);
    signal(SIGINT,   on_sigint);
    signal(SIGTERM,  on_sigint);

    update_term_size(&app);
    enable_raw_mode(&app);
    bool loaded = load_cache(&app);
    bool fresh = loaded && cache_is_fresh(app.root_node);
    if (!fresh) {
        start_scan(&app, false);
    }
    rebuild_view(&app, false);
    render(&app);
    app.need_cache_save = !fresh;

    while (!g_quit) {
        bool dirty = false;
        if (g_resized) {
            g_resized = 0;
            update_term_size(&app);
            dirty = true;
        }

        unsigned char c;
        ssize_t n = read(STDIN_FILENO, &c, 1);
        if (n == 1) {
            handle_key(&app, c);
            dirty = true;
        } else if (n < 0 && errno != EINTR && errno != EAGAIN) {
            break;
        }

        bool scanning = !scan_is_done(&app);
        if (scanning) {
            app.spin++;
            rebuild_view(&app, false);
            dirty = true;
        } else if (app.need_cache_save) {
            rebuild_view(&app, false);
            save_cache(&app);
            app.need_cache_save = false;
            dirty = true;
        }

        if (dirty && !g_quit) render(&app);
    }

    disable_raw_mode(&app);
    app_cleanup(&app);
    return 0;
}