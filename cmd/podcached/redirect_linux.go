package main

import "syscall"

// Not every Linux architecture has dup2.
func redirect(from, to int) error { return syscall.Dup3(from, to, 0) }
