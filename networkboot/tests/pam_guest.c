/* SPDX-License-Identifier: GPL-3.0-only */
/* Run only in a disposable guest against the pamfixture test account. */
#define _GNU_SOURCE
#include <grp.h>
#include <fcntl.h>
#include <pwd.h>
#include <security/pam_appl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/wait.h>
#include <unistd.h>

static int conversation(int n, const struct pam_message **messages,
                        struct pam_response **responses, void *password) {
  *responses = calloc(n, sizeof(**responses));
  if (!*responses)
    return PAM_BUF_ERR;
  for (int i = 0; i < n; ++i)
    if (messages[i]->msg_style == PAM_PROMPT_ECHO_OFF)
      (*responses)[i].resp = strdup(password);
  return PAM_SUCCESS;
}

static int mounted(const char *target) {
  FILE *f = fopen("/proc/mounts", "r");
  char line[4096];
  if (!f)
    abort();
  while (fgets(line, sizeof(line), f))
    if (strstr(line, target)) {
      fclose(f);
      return 1;
    }
  fclose(f);
  return 0;
}

static char password[4098];

static pam_handle_t *login_guest(int wrong) {
  static struct pam_conv conv[] = {{conversation, password},
                                   {conversation, "wrong-password"}};
  pam_handle_t *p = NULL;
  int rc = pam_start("stqr-fixture", "pamfixture", &conv[wrong], &p);
  if (rc != PAM_SUCCESS)
    exit(2);
  rc = pam_authenticate(p, 0);
  if (wrong) {
    if (rc != PAM_AUTH_ERR)
      exit(3);
    pam_end(p, rc);
    return NULL;
  }
  const char *stage = "authenticate";
  if (!rc) {
    stage = "account";
    rc = pam_acct_mgmt(p, 0);
  }
  if (!rc) {
    stage = "open session";
    rc = pam_open_session(p, 0);
  }
  if (rc || !mounted(" /home/pamfixture kstqr ")) {
    fprintf(stderr, "PAM %s or home mount failed (%d)\n", stage, rc);
    exit(4);
  }
  return p;
}

static void logout_guest(pam_handle_t *p) {
  if (pam_close_session(p, 0) || pam_end(p, PAM_SUCCESS))
    exit(5);
}

int main(int argc, char **argv) {
  if (argc != 3 || (strcmp(argv[1], "pxe") && strcmp(argv[1], "local")) ||
      (strcmp(argv[2], "write") && strcmp(argv[2], "read")) || mounted(" /home/pamfixture kstqr "))
    return 1;
  if (mounted(" / kstqr ") != !strcmp(argv[1], "pxe"))
    return 12;
  if (!fgets(password, sizeof(password), stdin))
    return 13;
  password[strcspn(password, "\n")] = 0;
  if (!*password || strlen(password) > 4096)
    return 13;
  login_guest(1);
  if (mounted(" /home/pamfixture kstqr "))
    return 6;
  pam_handle_t *a = login_guest(0), *b = login_guest(0);
  explicit_bzero(password, sizeof(password));
  logout_guest(a);
  if (!mounted(" /home/pamfixture kstqr "))
    return 7;
  pid_t pid = fork();
  if (pid == 0) {
    struct passwd *pw = getpwnam("pamfixture");
    if (!pw || !pw->pw_uid || setgroups(0, NULL) || setgid(pw->pw_gid) || setuid(pw->pw_uid))
      _exit(8);
    int writing = !strcmp(argv[2], "write");
    int fd = open("/home/pamfixture/probe", O_NOFOLLOW |
                  (writing ? O_CREAT | O_EXCL | O_WRONLY : O_RDONLY), 0600);
    char data[4];
    if (fd < 0 || (writing ? write(fd, "stqr", 4) != 4 || fsync(fd)
                           : read(fd, data, 4) != 4 || memcmp(data, "stqr", 4)))
      _exit(9);
    _exit(close(fd) != 0);
  }
  int status;
  if (pid < 0 || waitpid(pid, &status, 0) != pid || status)
    return 10;
  logout_guest(b);
  if (mounted(" /home/pamfixture kstqr ") != !strcmp(argv[1], "pxe"))
    return 11;
  puts("PAM_GUEST_OK");
}
