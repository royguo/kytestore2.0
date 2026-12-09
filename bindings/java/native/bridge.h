#pragma once

#include <cstdint>

#include "io_kytestore_Native.h"
#include "kytestore/c/blob.h"

namespace kytestore::jni {
inline kytestore_blob_handle_t* Handle(jlong peer) { return reinterpret_cast<kytestore_blob_handle_t*>(peer); }

// Preserve a pending JVM allocation failure. SDK errors always carry both public status words.
inline bool Check(JNIEnv* env, kytestore_blob_status_t status) {
  if (status.code == KYTESTORE_OK) return true;
  if (env->ExceptionCheck()) return false;
  jclass type = env->FindClass("io/kytestore/BlobException");
  if (!type) return false;
  jmethodID constructor = env->GetMethodID(type, "<init>", "(II)V");
  if (constructor) {
    auto error = static_cast<jthrowable>(env->NewObject(type, constructor, status.code, status.cause_code));
    if (error) env->Throw(error);
  }
  return false;
}
}  // namespace kytestore::jni
