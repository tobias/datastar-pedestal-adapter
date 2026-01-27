(ns org.tcrawley.datastar-pedestal-adapter-test
  (:require
    [cheshire.core :as json]
    [clojure.test :refer [deftest is use-fixtures]]
    [hato.client :as hc]
    [io.pedestal.connector :as conn]
    [io.pedestal.http.jetty :as pedestal.jetty]
    [matcher-combinators.test]
    [org.tcrawley.datastar-pedestal-adapter :as d*.pedestal]
    [starfederation.datastar.clojure.api :as d*]))

(def server (atom nil))

(defn stop-pedestal
  []
  (when-some [p @server]
    (conn/stop! p)))

(defn stop-pedestal-fixture
  [f]
  (try
    (f)
    (finally
      (stop-pedestal))))

(use-fixtures :each stop-pedestal-fixture)

(defn ->interceptor
  [handler-fn on-close-fn]
  {:name ::test-interceptor
   :enter (fn [ctx]
            (d*.pedestal/->sse-response
              ctx
              {d*.pedestal/on-close on-close-fn
               d*.pedestal/on-open  handler-fn}))})

(defn start-pedestal
  [handler-fn on-close-fn]
  (stop-pedestal)
  (let [pedestal
        (-> (conn/default-connector-map 8989)
            (conn/with-default-interceptors)
            (conn/with-routes #{["/"
                                 :get (->interceptor handler-fn on-close-fn)
                                 :route-name :test]})
            (pedestal.jetty/create-connector nil))]
    (reset! server (conn/start! pedestal))))

(deftest a-test
  (let [closed-p (promise)]
    (start-pedestal
     (fn [sse]
       (d*/patch-elements! sse "<div>1</div>")
       (d*/patch-elements-seq! sse ["<div>2</div>" "<div>3</div>"])
       (d*/patch-signals! sse (json/encode {:$abc true}))
       (d*/close-sse! sse))
     (fn [_ reason]
       (deliver closed-p reason)))

    (let [response (hc/get "http://localhost:8989/")]
      (is (match?
           {:body
            "event: datastar-patch-elements
data: elements <div>1</div>

event: datastar-patch-elements
data: elements <div>2</div>
data: elements <div>3</div>

event: datastar-patch-signals
data: signals {\"$abc\":true}

"
            :content-type :text/event-stream
            :status 200}
           response))

      (is (= :server-close (deref closed-p 1000 ::timeout))))))
