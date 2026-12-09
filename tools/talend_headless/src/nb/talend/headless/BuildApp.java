package nb.talend.headless;

import java.io.File;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.eclipse.core.resources.ResourcesPlugin;
import org.eclipse.core.runtime.IProgressMonitor;
import org.eclipse.core.runtime.NullProgressMonitor;
import org.eclipse.core.runtime.Platform;
import org.eclipse.core.runtime.jobs.Job;
import org.eclipse.equinox.app.IApplication;
import org.eclipse.equinox.app.IApplicationContext;
import org.eclipse.swt.widgets.Display;
import org.eclipse.ui.PlatformUI;
import org.eclipse.ui.application.WorkbenchAdvisor;
import org.talend.core.GlobalServiceRegister;
import org.talend.core.model.general.ConnectionBean;
import org.talend.core.model.general.Project;
import org.talend.core.model.properties.ProcessItem;
import org.talend.core.model.properties.PropertiesFactory;
import org.talend.core.model.properties.User;
import org.talend.core.model.repository.ERepositoryObjectType;
import org.talend.core.model.repository.IRepositoryViewObject;
import org.talend.core.repository.model.ProxyRepositoryFactory;
import org.talend.designer.codegen.ICodeGeneratorService;
import org.talend.designer.core.model.utils.emf.talendfile.ElementParameterType;
import org.talend.designer.core.model.utils.emf.talendfile.NodeType;
import org.talend.repository.items.importexport.handlers.ImportExportHandlersManager;
import org.talend.repository.items.importexport.handlers.model.ImportItem;
import org.talend.repository.items.importexport.manager.ResourcesManager;
import org.talend.repository.items.importexport.ui.managers.ResourcesManagerFactory;
import org.talend.repository.ui.login.LoginHelper;
import org.talend.repository.ui.wizards.exportjob.JavaJobScriptsExportWSWizardPage.JobExportType;
import org.talend.repository.ui.wizards.exportjob.scriptsmanager.BuildJobManager;
import org.talend.repository.ui.wizards.exportjob.scriptsmanager.JobScriptsManager.ExportChoice;

/**
 * Headless "Import Items" + "Build Job" for Talend Open Studio 8.0.1 (the GUI's own classes, no window).
 *
 * Args: -workspace <dir> [-project LOCAL_PROJECT] [-import <dir>;<dir>...] [-jobs a,b] [-out <dir>] [-context Default]
 * Exit code 0 = every requested job built; 1 = something failed (details on stdout, prefixed "[headless]").
 */
public class BuildApp implements IApplication {

    private final IProgressMonitor monitor = new NullProgressMonitor();

    @Override
    public Object start(IApplicationContext context) throws Exception {
        Map<String, String> a = parse(Platform.getApplicationArgs());
        Display display = PlatformUI.createDisplay();
        try {
            Project project = login(a.get("-workspace"), a.getOrDefault("-project", "LOCAL_PROJECT"));
            log("logged on to " + project.getLabel());
            // Build Job needs a running workbench (like the GUI), but no window is ever opened.
            PlatformUI.createAndRunWorkbench(display, new WorkbenchAdvisor() {
                @Override
                public String getInitialWindowPerspectiveId() {
                    return null;
                }

                @Override
                public boolean openWindows() {
                    return true;
                }

                @Override
                public void postStartup() {
                    display.asyncExec(() -> {
                        work(a);
                        PlatformUI.getWorkbench().close();
                    });
                }
            });
            ProxyRepositoryFactory.getInstance().logOffProject();
            log(failed == 0 ? "DONE" : "DONE with " + failed + " failure(s)");
            return failed == 0 ? IApplication.EXIT_OK : Integer.valueOf(1);
        } catch (Throwable t) {
            log("FATAL " + t);
            t.printStackTrace(System.out);
            return Integer.valueOf(1);
        } finally {
            display.dispose();
        }
    }

    private int failed = 0;

    private void work(Map<String, String> a) {
        try {
            initCodeGenerator();
            if (a.containsKey("-import")) {
                for (String dir : a.get("-import").split(";")) {
                    importDir(new File(dir));
                }
            }
            fillRunJobChildIds();
        } catch (Throwable t) {
            failed++;
            log("IMPORT FAILED: " + t);
            t.printStackTrace(System.out);
            return;
        }
        if (a.containsKey("-jobs")) {
            for (String job : a.get("-jobs").split(",")) {
                try {
                    build(job.trim(), new File(a.get("-out")), a.getOrDefault("-context", "Default"));
                } catch (Throwable t) {
                    failed++;
                    log("BUILD FAILED " + job + ": " + t);
                    t.printStackTrace(System.out);
                }
            }
        }
        try {
            ResourcesPlugin.getWorkspace().save(true, monitor);
        } catch (Throwable t) {
            log("workspace save: " + t);
        }
    }

    /**
     * Import leaves tRunJob's child id (PROCESS:PROCESS_TYPE_PROCESS) blank for these exports, and code generation
     * then cannot find the child. Fill it from the child label (PROCESS), as Talend's own
     * FillTRunJobReferenceParametersMigrationTask does, and save the parent.
     */
    private void fillRunJobChildIds() throws Exception {
        ProxyRepositoryFactory factory = ProxyRepositoryFactory.getInstance();
        Map<String, String> idByLabel = new HashMap<>();
        List<ProcessItem> items = new ArrayList<>();
        for (IRepositoryViewObject o : factory.getAll(ERepositoryObjectType.PROCESS)) {
            ProcessItem item = (ProcessItem) o.getProperty().getItem();
            idByLabel.put(o.getLabel(), o.getId());
            items.add(item);
        }
        for (ProcessItem item : items) {
            boolean changed = false;
            for (Object n : item.getProcess().getNode()) {
                NodeType node = (NodeType) n;
                if (!"tRunJob".equals(node.getComponentName())) {
                    continue;
                }
                String label = null;
                ElementParameterType idParam = null;
                for (Object p : node.getElementParameter()) {
                    ElementParameterType ep = (ElementParameterType) p;
                    if ("PROCESS".equals(ep.getName())) {
                        label = ep.getValue();
                    } else if ("PROCESS:PROCESS_TYPE_PROCESS".equals(ep.getName())) {
                        idParam = ep;
                    }
                }
                if (idParam != null && (idParam.getValue() == null || idParam.getValue().isEmpty())
                        && idByLabel.containsKey(label)) {
                    idParam.setValue(idByLabel.get(label));
                    changed = true;
                    log("tRunJob in " + item.getProperty().getLabel() + " -> child " + label);
                } else if (idParam != null && (idParam.getValue() == null || idParam.getValue().isEmpty())) {
                    log("WARNING tRunJob in " + item.getProperty().getLabel() + ": child " + label + " not imported");
                }
            }
            if (changed) {
                factory.save(item);
            }
        }
    }

    /** The GUI compiles/loads the JET code-generation templates right after login; Build Job needs them. */
    private void initCodeGenerator() throws InterruptedException {
        ICodeGeneratorService cg = (ICodeGeneratorService) GlobalServiceRegister.getDefault()
                .getService(ICodeGeneratorService.class);
        Job job = cg.initializeTemplates();
        log("initialising code generator templates");
        Display display = Display.getCurrent();
        while (job != null && job.getState() != Job.NONE) {   // keep the UI thread pumping: the job may syncExec
            if (!display.readAndDispatch()) {
                Thread.sleep(50);
            }
        }
        log("code generator ready");
    }

    private Project login(String workspace, String projectName) throws Exception {
        LoginHelper helper = LoginHelper.getInstance();
        ConnectionBean bean = null;
        for (ConnectionBean c : helper.getPerReader().readConnections()) {
            if ("local".equals(c.getRepositoryId())) {
                bean = c;
                break;
            }
        }
        if (bean == null) {
            bean = ConnectionBean.getDefaultConnectionBean();
        }
        if (workspace != null) {
            bean.setWorkSpace(workspace);
        }
        Project project = helper.getProjectByName(helper.getProjects(bean), projectName);
        if (project == null) {
            throw new IllegalStateException("project not found: " + projectName);
        }
        // what the GUI login dialog sets up before logIn: current user + project in the repository context
        User user = PropertiesFactory.eINSTANCE.createUser();
        user.setLogin(bean.getUser() == null || bean.getUser().isEmpty() ? "headless@local" : bean.getUser());
        LoginHelper.setRepositoryContextInContext(bean, user, project, null);
        if (!helper.logIn(bean, project)) {
            throw new IllegalStateException("logon failed for " + projectName);
        }
        return project;
    }

    private void importDir(File dir) throws Exception {
        ResourcesManager rm = ResourcesManagerFactory.getInstance().createFileUnityManager(dir).doUnify();
        try {
            ImportExportHandlersManager im = new ImportExportHandlersManager();
            List<ImportItem> valid = new ArrayList<>();
            for (ImportItem item : im.populateImportingItems(rm, true, monitor)) {
                if (item.isValid()) {
                    valid.add(item);
                } else {
                    log("skip " + item.getItemName() + " " + item.getErrors());
                }
            }
            ImportItem[] all = valid.toArray(new ImportItem[0]);
            im.importItemRecords(monitor, rm, valid, true, all, null);
            log("imported " + valid.size() + " item(s) from " + dir);
        } finally {
            rm.closeResource();
        }
    }

    private void build(String jobName, File outDir, String contextName) throws Exception {
        ProcessItem item = null;
        for (IRepositoryViewObject o : ProxyRepositoryFactory.getInstance().getAll(ERepositoryObjectType.PROCESS)) {
            if (o.getLabel().equals(jobName)) {
                item = (ProcessItem) o.getProperty().getItem();
            }
        }
        if (item == null) {
            throw new IllegalStateException("job not in project: " + jobName);
        }
        String version = item.getProperty().getVersion();
        Map<ExportChoice, Object> ch = new EnumMap<>(ExportChoice.class);
        ch.put(ExportChoice.needLauncher, true);
        ch.put(ExportChoice.launcherName, "All");
        ch.put(ExportChoice.needSystemRoutine, true);
        ch.put(ExportChoice.needUserRoutine, true);
        ch.put(ExportChoice.needTalendLibraries, true);
        ch.put(ExportChoice.needJobItem, false);
        ch.put(ExportChoice.needJobScript, true);
        ch.put(ExportChoice.needSourceCode, false);
        ch.put(ExportChoice.needContext, true);
        ch.put(ExportChoice.contextName, contextName);
        ch.put(ExportChoice.applyToChildren, true);
        ch.put(ExportChoice.binaries, true);
        ch.put(ExportChoice.includeLibs, true);
        ch.put(ExportChoice.needDependencies, true);
        ch.put(ExportChoice.executeTests, false);
        outDir.mkdirs();
        String zip = new File(outDir, jobName + "_" + version + ".zip").getAbsolutePath();
        log("building " + jobName + " " + version + " -> " + zip);
        BuildJobManager.getInstance().buildJob(zip, item, version, contextName, ch, JobExportType.POJO, monitor);
        if (!new File(zip).isFile()) {
            throw new IllegalStateException("build produced no zip: " + zip);
        }
        log("built " + zip);
    }

    private static Map<String, String> parse(String[] args) {
        Map<String, String> m = new HashMap<>();
        for (int i = 0; i < args.length; i++) {
            if (args[i].startsWith("-") && i + 1 < args.length && !args[i + 1].startsWith("-")) {
                m.put(args[i], args[++i]);
            }
        }
        return m;
    }

    private static void log(String s) {
        System.out.println("[headless] " + s);
        System.out.flush();
    }

    @Override
    public void stop() {
    }
}
