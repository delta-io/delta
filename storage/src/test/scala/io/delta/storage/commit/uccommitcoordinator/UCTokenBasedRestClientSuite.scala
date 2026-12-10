/*
 * Copyright (2026) The Delta Lake Project Authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package io.delta.storage.commit.uccommitcoordinator

import java.net.{InetSocketAddress, URI}
import java.nio.charset.StandardCharsets
import java.util.Optional

import com.sun.net.httpserver.HttpServer
import org.scalatest.funsuite.AnyFunSuite

class UCTokenBasedRestClientSuite extends AnyFunSuite {

  test("getCommits resolves published and staged commit file names to their directories") {
    val responseJson =
      """{"commits":[""" +
      """{"version":1,"file_name":"00000000000000000001.json","file_size":100,""" +
      """"timestamp":1000,"file_modification_timestamp":1001},""" +
      """{"version":2,"file_name":"00000000000000000002.uuid.json","file_size":200,""" +
      """"timestamp":2000,"file_modification_timestamp":2001}""" +
      """],"latest_table_version":2}"""
    val server = HttpServer.create(new InetSocketAddress("localhost", 0), 0)
    server.createContext("/api/2.1/unity-catalog/delta/preview/commits", exchange => {
      val requestBody = exchange.getRequestBody
      try {
        while (requestBody.read() != -1) {}
      } finally {
        requestBody.close()
      }
      val responseBytes = responseJson.getBytes(StandardCharsets.UTF_8)
      exchange.getResponseHeaders.set("Content-Type", "application/json")
      exchange.sendResponseHeaders(200, responseBytes.length)
      val responseBody = exchange.getResponseBody
      try {
        responseBody.write(responseBytes)
      } finally {
        responseBody.close()
        exchange.close()
      }
    })
    server.start()
    val client = new UCTokenBasedRestClient(
      s"http://localhost:${server.getAddress.getPort}", "test-token")
    try {
      val response = client.getCommits(
        "test-table-id",
        new URI("s3://bucket/path/to/table"),
        Optional.empty(),
        Optional.empty())
      val paths = (0 until response.getCommits.size()).map { index =>
        response.getCommits.get(index).getFileStatus.getPath.toString
      }
      assert(paths === Seq(
        "s3://bucket/path/to/table/_delta_log/00000000000000000001.json",
        "s3://bucket/path/to/table/_delta_log/_staged_commits/00000000000000000002.uuid.json"))
    } finally {
      try {
        client.close()
      } finally {
        server.stop(0)
      }
    }
  }
}
