/*
 * Copyright 2026 Ratchet Contributors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package run.ratchet.testsuite.deployment;

import jakarta.inject.Inject;
import jakarta.servlet.ServletException;
import jakarta.servlet.annotation.WebServlet;
import jakarta.servlet.http.HttpServlet;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import run.ratchet.store.spi.JobStore;

/** Activates the production CDI store during deployment and exposes the failure to the client. */
@WebServlet(urlPatterns = "/dialects", loadOnStartup = 1)
public class MultipleDialectServlet extends HttpServlet {
  @Inject private JobStore store;
  private String diagnostic;

  @Override
  public void init() throws ServletException {
    try {
      store.countPendingJobs();
      throw new ServletException("Accepted multiple SQL dialects");
    } catch (RuntimeException failure) {
      for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
        if (cause instanceof IllegalStateException
            && cause.getMessage() != null
            && cause.getMessage().startsWith("Ratchet requires exactly one SQL dialect")) {
          diagnostic = cause.getMessage();
          return;
        }
      }
      throw new ServletException("Unrelated deployment failure", failure);
    }
  }

  @Override
  protected void doGet(HttpServletRequest request, HttpServletResponse response)
      throws IOException {
    response.setContentType("text/plain");
    response.getWriter().print(diagnostic);
  }
}
