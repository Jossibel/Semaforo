import ec.edu.unl.semaforos.algoritmos.anillo.AnilloLogico;
import ec.edu.unl.semaforos.algoritmos.consenso.GeneralesBizantinos;
import ec.edu.unl.semaforos.algoritmos.eleccion.*;
import ec.edu.unl.semaforos.algoritmos.exclusion.*;
import ec.edu.unl.semaforos.algoritmos.reloj.*;
import ec.edu.unl.semaforos.comunicacion.*;
import java.util.*; import java.util.concurrent.*; import java.util.concurrent.atomic.*;

public class PruebaAlgoritmos {
  static List<Integer> ids=List.of(1,2,3,4);
  static Set<Integer> caidos=ConcurrentHashMap.newKeySet();
  static ScheduledExecutorService red=Executors.newScheduledThreadPool(4);
  static Random rnd=new Random(7);
  static Map<Integer,N> nodos=new ConcurrentHashMap<>();
  static RelojLamport lamportServ=new RelojLamport();
  static AtomicInteger dentro=new AtomicInteger(), maxDentro=new AtomicInteger(), entradas=new AtomicInteger();
  static boolean verbose=true;
  static void log(String s){ if(verbose) System.out.println(s); }

  static class N { int id; RelojLamport lam=new RelojLamport(); RelojFisico rf; AlgoritmoBully bully; AnilloLogico anillo; EleccionAnillo ea; AlgoritmoCristian cr; AlgoritmoBerkeley bk; ExclusionCentralizada ce; RicartAgrawala ra; TokenRing tr; GeneralesBizantinos bz; volatile boolean traidor; volatile int verde;
    ScheduledExecutorService pl=Executors.newScheduledThreadPool(2);
    N(int id){ this.id=id; rf=new RelojFisico(id*2000L-5000L,0);
      Transporte t=new Transporte(){
        public void enviar(int d,TipoMensaje tp,Map<String,Object> x){ if(caidos.contains(id))return; entregar(new Mensaje(tp,id,d,lam.alEnviar(),x),d);}
        public void difundir(TipoMensaje tp,Map<String,Object> x){ if(caidos.contains(id))return; Mensaje m=new Mensaje(tp,id,0,lam.alEnviar(),x); for(int d:ids) if(d!=id) entregar(m,d);} };
      java.util.function.Consumer<String> r=s->log("  [n"+id+" L="+lam.valor()+"] "+s);
      bully=new AlgoritmoBully(id,ids,t,pl,r,300,800,1500);
      anillo=new AnilloLogico(id,ids,t,pl,r,300);
      ea=new EleccionAnillo(id,anillo,bully::establecerCoordinador,r);
      cr=new AlgoritmoCristian(t,rf,r);
      bk=new AlgoritmoBerkeley(id,t,rf,pl,r,500,10000);
      ce=new ExclusionCentralizada(id,t,bully::getCoordinador,pl,r);
      ra=new RicartAgrawala(id,ids,t,lam,pl,r,1500);
      tr=new TokenRing(id,anillo,pl,r,100,4000);
      bz=new GeneralesBizantinos(id,ids,t,pl,r,()->traidor,v->verde=v,600);
    }
    void procesar(Mensaje m){ lam.alRecibir(m.lamport());
      switch(m.tipo()){
        case ELECCION,OK,COORDINADOR,LATIDO->bully.recibir(m);
        case ANILLO_ELECCION,ANILLO_COORDINADOR->{anillo.confirmarRecepcion(m);ea.recibir(m);}
        case TOKEN->{anillo.confirmarRecepcion(m);tr.recibir(m);}
        case ACK_ANILLO->anillo.recibirAck(m);
        case RESPUESTA_HORA->cr.recibir(m);
        case BERKELEY_SOLICITUD,BERKELEY_RESPUESTA,BERKELEY_AJUSTE->bk.recibir(m);
        case CENT_SOLICITUD,CENT_CONCEDIDO,CENT_LIBERAR->ce.recibir(m);
        case RA_SOLICITUD,RA_RESPUESTA,RA_DIFERIDO->ra.recibir(m);
        case BIZ_ORDEN,BIZ_REENVIO->bz.recibir(m);
        default->{} } }
    void usar(ExclusionMutua em){ em.solicitar(()->{ int d=dentro.incrementAndGet(); maxDentro.accumulateAndGet(d,Math::max); entradas.incrementAndGet(); log("  >>> nodo "+id+" ENTRA al tramo ("+em.nombre()+"), dentro="+d);
        pl.schedule(()->{ dentro.decrementAndGet(); log("  <<< nodo "+id+" SALE"); em.liberar();},200,TimeUnit.MILLISECONDS);}); }
  }
  static void entregar(Mensaje m,int d){
    if(d==Mensaje.SERVIDOR_TIEMPO){ red.schedule(()->{ lamportServ.alRecibir(m.lamport());
        Mensaje r=new Mensaje(TipoMensaje.RESPUESTA_HORA,100,m.origen(),lamportServ.alEnviar(),Map.of("hora",System.currentTimeMillis()));
        entregar(r,m.origen());},10+rnd.nextInt(30),TimeUnit.MILLISECONDS); return; }
    if(caidos.contains(d)) return;
    red.schedule(()->{ if(!caidos.contains(d)) nodos.get(d).procesar(m);},5+rnd.nextInt(40),TimeUnit.MILLISECONDS); }
  static void desfases(String t){ StringBuilder b=new StringBuilder(t+": "); for(int id:ids) b.append("n"+id+"="+nodos.get(id).rf.diferenciaConReal()+"ms  "); System.out.println(b); }
  static void coords(){ StringBuilder b=new StringBuilder("coordinador visto por cada nodo: "); for(int id:ids) b.append("n"+id+(caidos.contains(id)?"(caído)":"")+"->"+nodos.get(id).bully.getCoordinador()+"  "); System.out.println(b); }
  static void sep(String t){ System.out.println("\n========== "+t+" =========="); }
  static void prueba(String nombre, java.util.function.Function<N,ExclusionMutua> f, long espera) throws Exception{
    sep("EXCLUSIÓN MUTUA: "+nombre+" (los 4 nodos piden el tramo a la vez, 2 veces)");
    dentro.set(0);maxDentro.set(0);entradas.set(0);
    for(int k=0;k<2;k++){ for(int id:ids) if(!caidos.contains(id)) nodos.get(id).usar(f.apply(nodos.get(id))); Thread.sleep(espera);}
    System.out.println("RESULTADO "+nombre+": entradas="+entradas.get()+" máximo de nodos dentro a la vez="+maxDentro.get()+(maxDentro.get()==1?"  -> OK":"  -> FALLA"));
  }
  public static void main(String[] a) throws Exception{
    for(int id:ids) nodos.put(id,new N(id));
    ScheduledExecutorService per=Executors.newScheduledThreadPool(2);
    per.scheduleAtFixedRate(()->{ for(int id:ids) if(!caidos.contains(id)) nodos.get(id).bully.revisarLatido(); },100,400,TimeUnit.MILLISECONDS);
    per.scheduleAtFixedRate(()->{ for(int id:ids){ N n=nodos.get(id); if(!caidos.contains(id)&&Objects.equals(n.bully.getCoordinador(),id)) n.tr.revisarPerdida(); } },1000,500,TimeUnit.MILLISECONDS);

    sep("ELECCIÓN BULLY INICIAL"); verbose=false; Thread.sleep(2500); coords();

    sep("BERKELEY (lo ejecuta el coordinador 4)"); verbose=true; desfases("antes"); nodos.get(4).bk.iniciarRonda(); Thread.sleep(1200); desfases("después");

    sep("CRISTIAN (cada nodo pide la hora al servidor)"); for(int id:ids) nodos.get(id).rf.ajustar((id-2)*1500L); desfases("antes"); for(int id:ids) nodos.get(id).cr.sincronizar(); Thread.sleep(500); desfases("después");

    prueba("CENTRALIZADO", n->n.ce, 2500);
    prueba("RICART-AGRAWALA", n->n.ra, 2500);
    verbose=false; for(int id:ids) nodos.get(id).tr.iniciar(); Thread.sleep(300); verbose=true;
    prueba("TOKEN RING", n->n.tr, 3000);

    sep("TOKEN RING: cae el nodo que tiene el token"); verbose=false;
    int quien=-1; for(int i=0;i<200&&quien<0;i++){ for(int id:List.of(1,2,3)) if(nodos.get(id).tr.tieneToken()) quien=id; if(quien<0) Thread.sleep(5);} 
    verbose=true; System.out.println("cae el nodo "+quien+" con el token"); caidos.add(quien); Thread.sleep(5500);
    caidos.remove(quien); nodos.get(quien).bully.reiniciar(); verbose=false; Thread.sleep(1500); verbose=true;
    prueba("TOKEN RING después de regenerar", n->n.tr, 3500);

    sep("RICART-AGRAWALA con el nodo 2 caído"); caidos.add(2); prueba("RICART con nodo caído", n->n.ra, 3500); caidos.remove(2); verbose=false; Thread.sleep(1500); verbose=true;

    sep("ELECCIÓN POR ANILLO: cae el nodo 4 y el nodo 1 inicia"); caidos.add(4); for(int id:ids) nodos.get(id).bully.setEleccionAlterna(()->{}); Thread.sleep(200); nodos.get(1).ea.iniciar(); Thread.sleep(2500); coords();
    caidos.remove(4); verbose=false; nodos.get(4).bully.setEleccionAlterna(null); for(int id:ids) nodos.get(id).bully.setEleccionAlterna(null); nodos.get(4).bully.reiniciar(); Thread.sleep(1500); verbose=true; coords();

    sep("BIZANTINOS: comandante 4 leal propone 25 s, el nodo 2 es TRAIDOR"); nodos.get(2).traidor=true; nodos.get(4).bz.proponer(25); Thread.sleep(1000);
    for(int id:ids) System.out.print("n"+id+(nodos.get(id).traidor?"(traidor)":"")+" verde="+nodos.get(id).verde+"  "); System.out.println();
    sep("BIZANTINOS: el comandante 4 es TRAIDOR"); nodos.get(2).traidor=false; nodos.get(4).traidor=true; nodos.get(4).bz.proponer(25); Thread.sleep(1000);
    for(int id:ids) System.out.print("n"+id+(nodos.get(id).traidor?"(traidor)":"")+" verde="+nodos.get(id).verde+"  "); System.out.println();
    System.exit(0);
  }
}
